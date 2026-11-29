package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.requireCurrent;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.LocalBrokerMtlsResolver;
import com.nereusstream.delay.ownership.OwnedCheckpointIo;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.TargetDestinationSdkBudget;
import com.nereusstream.delay.ownership.TargetRecoveryCredentialAuthorization;
import com.nereusstream.delay.ownership.TargetSdkCleanupFailure;
import com.nereusstream.delay.ownership.TargetWorkerRuntimeConfigLoader;
import com.nereusstream.delay.ownership.TargetWorkerRuntimeConfigTest;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.TargetKafkaReceiptMapping;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.store.SharedRocksDbResources;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.WorkerNativeResourceLedger;
import com.nereusstream.delay.store.WorkerRuntimeResourceObservation;
import com.nereusstream.delay.transport.KafkaClientArtifactMtlsConfiguration;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetReceiptReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerResourceGuard;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Isolated recovery-only material custodian, real Kafka permission probe, and pre-reserved SDK use. */
final class TargetKafkaK2RecoveryCredentialFixture {
    private static final String PRINCIPAL = "User:CN=k2-recovery";
    private static final String VERIFIER = "isolated-k2-recovery-broker-verifier";
    private static final Duration TIMEOUT = Duration.ofSeconds(12);
    private static final long MIB = 1L << 20;
    private static final int PRODUCER_BYTES = 2 << 20;
    private static final int SOCKET_BYTES = 64 << 10;
    private static final LocalBrokerMtlsResolver.Limits MATERIAL_LIMITS =
            new LocalBrokerMtlsResolver.Limits(32 << 10, 64 << 10, 3, 1, 128 << 10);

    private TargetKafkaK2RecoveryCredentialFixture() {}

    static boolean enabled() {
        return "1".equals(System.getenv("NEREUS_DELAY_K2_VERIFY_RECOVERY_CREDENTIAL"));
    }

    /** These read-only topic ACLs are part of the original protected Broker image. */
    static void prepare(Admin setup, String target, String receipt, byte[] producer) throws Exception {
        final String transaction = new String(producer, StandardCharsets.US_ASCII);
        setup.createAcls(List.of(
                        allow(ResourceType.TOPIC, target, AclOperation.DESCRIBE),
                        allow(ResourceType.TOPIC, receipt, AclOperation.DESCRIBE),
                        allow(ResourceType.TOPIC, receipt, AclOperation.READ),
                        allow(ResourceType.TRANSACTIONAL_ID, transaction, AclOperation.DESCRIBE),
                        allow(ResourceType.TRANSACTIONAL_ID, transaction, AclOperation.WRITE)))
                .all()
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static AclBinding allow(ResourceType type, String resource, AclOperation operation) {
        return new AclBinding(
                new ResourcePattern(type, resource, PatternType.LITERAL),
                new AccessControlEntry(PRINCIPAL, "*", operation, AclPermissionType.ALLOW));
    }

    static PublishEvidence observe(
            TargetKafkaReceiptMtlsFixture tls,
            Admin setup,
            Path budgetDirectory,
            OxiaSyncTargetKafkaReceiptProtectionCatalog catalog,
            TargetKafkaReceiptMtlsFixture.Active active,
            TargetPublishOutcomeStore store,
            TargetPublishOutcomeStore.KafkaUnknown unknown,
            TargetPublishOutcomeStore.KafkaRecoveryPending pending,
            OxiaOwnerLeaseStore leases,
            OwnerLease lease,
            OwnerIdentity owner,
            TargetStoreBackend.ReadAuthority reads,
            ThreadPoolExecutor io)
            throws Exception {
        final var mapping = unknown.mapping();
        final Runnable requireOwner = () -> {
            requireCurrent(leases, lease);
            assertTrue(lease.matchesTargetPublishOwner(owner));
        };
        try (var probeClient = Admin.create(tls.recovery());
                var funds = new Funds(budgetDirectory);
                var signed = provision(
                        owner,
                        pending.tenantScope(),
                        mapping,
                        active,
                        new BrokerPermission(setup, probeClient, mapping))) {
            final var allocation = funds.budget.reserve("cold-k2-recovery", funds.cost);
            final var client = new NativeClients();
            final var material = new AtomicReference<LocalBrokerMtlsResolver.TargetRecoveryReceipt>();
            final var retainedFailure = new AtomicReference<TargetSdkCleanupFailure>();
            final var operation = OwnedCheckpointIo.submit(
                    guard -> {
                        final LocalBrokerMtlsResolver.TargetRecoveryReceipt receipt;
                        try {
                            receipt = signed.resolver()
                                    .resolveTargetRecovery(
                                            signed.authorizationFile(),
                                            mapping,
                                            owner,
                                            pending.tenantScope(),
                                            signed.trust(),
                                            TargetKafkaK2RecoveryCredentialFixture::now,
                                            allocation,
                                            guard);
                        } catch (TargetSdkCleanupFailure held) {
                            retainedFailure.set(held);
                            throw held;
                        }
                        material.set(receipt);
                        assertEquals(funds.cost, funds.budget.usage());
                        assertFalse(signed.retirementAvailable());
                        assertArrayEquals(
                                signed.authorization().digest(),
                                receipt.authorization().digest());
                        final KafkaClientArtifactTargetReceiptReader.Protection protection = (actual, next) -> {
                            guard.run();
                            assertArrayEquals(mapping.canonicalBytes(), actual.canonicalBytes());
                            assertTrue(next >= active.binding().scanStartOffset());
                            receipt.requireCurrent(actual, now());
                            final var anchor = catalog.requireAnchor(active.protection(), active.binding());
                            catalog.requirePrepared(active.protection(), anchor, unknown.admission());
                            final var current =
                                    store.readKafkaRecoveryPending(budget(), unknown.admission(), actual, reads);
                            pending.requireContinuation(current);
                            current.requireUnknown(unknown);
                            receipt.requireCurrent(actual, now());
                            guard.run();
                        };
                        catalog.adopt(pending.adoption());
                        final byte[] publicInputs = receipt.archivePublicInputs();
                        assertTrue(publicInputs.length > 0);
                        assertFalse(
                                new String(publicInputs, StandardCharsets.ISO_8859_1).contains("BEGIN PRIVATE KEY"));
                        final var evidence = client.fenceAndRead(mapping, receipt, protection);
                        System.out.printf(
                                "K2 recovery credential: principal=%s mapping=%s authorization=%s publicInputs=%s%n",
                                PRINCIPAL,
                                Bytes.hex(mapping.mappingId()),
                                Bytes.hex(signed.authorization().digest()),
                                Bytes.hex(Bytes.sha256(publicInputs)));
                        return evidence;
                    },
                    requireOwner,
                    io);
            final PublishEvidence evidence;
            try {
                evidence = operation.receipt().get(50, TimeUnit.SECONDS);
                assertTrue(operation.ioExited());
                assertFalse(signed.retirementAvailable(), "material was released before native close");
                assertEquals(1, funds.budget.clients());
            } finally {
                if (!operation.ioExited()) {
                    operation.requestStop();
                    operation.receipt().handle((ignored, failure) -> null).get(25, TimeUnit.SECONDS);
                }
                assertTrue(operation.ioExited(), "original native I/O must exit before releasing its material");
                client.closeNative();
                if (material.get() != null) {
                    final var receipt = material.get();
                    assertFalse(signed.retirementAvailable());
                    receipt.close();
                    assertTrue(receipt.closeCompleted());
                } else if (retainedFailure.get() != null) {
                    retainedFailure.get().retryClose();
                } else if (!allocation.released()) {
                    allocation.releaseUnstarted();
                }
            }
            assertTrue(signed.retirementAvailable());
            assertTrue(allocation.released());
            assertEquals(0, funds.budget.clients());
            assertEquals(CapacityVector.empty(), funds.budget.usage());
            assertEquals(funds.baseline, funds.resources.nativeResourceLedger().snapshot());
            System.out.println(
                    "K2 recovery credential: native and I/O exit confirmed; material lock and budget released");
            return evidence;
        }
    }

    private static final class NativeClients {
        private KafkaProducer<byte[], byte[]> producer;
        private KafkaProducer.ConstructionCleanupFailure partial;
        private KafkaClientArtifactTargetReceiptReader reader;
        private TargetSdkCleanupFailure readerOpening;

        PublishEvidence fenceAndRead(
                TargetKafkaReceiptMapping mapping,
                LocalBrokerMtlsResolver.TargetRecoveryReceipt material,
                KafkaClientArtifactTargetReceiptReader.Protection protection) {
            final var receipt = mapping.admission().kafkaReceipt();
            final var target = mapping.admission().publication().physical();
            final long start = receipt.scanStartOffset();
            protection.requireCurrent(mapping, start);
            final Map<String, Object> config = KafkaClientArtifactMtlsConfiguration.applyTargetRecovery(
                    Map.of(
                            "bootstrap.servers",
                            required("kafkaBootstrap"),
                            "enable.metrics.push",
                            false,
                            "send.buffer.bytes",
                            SOCKET_BYTES,
                            "receive.buffer.bytes",
                            SOCKET_BYTES,
                            "request.timeout.ms",
                            10_000,
                            "default.api.timeout.ms",
                            12_000),
                    material);
            final var write = new HashMap<>(config);
            write.put(
                    "transactional.id",
                    new String(mapping.admission().channel().context().producerIdentity(), StandardCharsets.US_ASCII));
            write.put("enable.idempotence", true);
            write.put("acks", "all");
            write.put("max.in.flight.requests.per.connection", 1);
            write.put("linger.ms", 0);
            write.put("max.block.ms", 12_000L);
            write.put("delivery.timeout.ms", 12_000);
            write.put("transaction.timeout.ms", 12_000);
            write.put("buffer.memory", (long) PRODUCER_BYTES);
            write.put("max.request.size", 1 << 20);
            try {
                producer = new KafkaProducer<>(write, new ByteArraySerializer(), new ByteArraySerializer());
            } catch (KafkaProducer.ConstructionCleanupFailure failure) {
                partial = failure;
                throw failure;
            }
            final var physicalTarget = new ProducerResourceGuard(
                    receipt.receiptResource().authenticatedClusterId(),
                    receipt.targetPhysicalTopic(),
                    uuid(target.resource().kafka().nativeTopicUuid()),
                    Math.toIntExact(target.physicalPartition()));
            final var physicalReceipt = new ProducerResourceGuard(
                    receipt.receiptResource().authenticatedClusterId(),
                    receipt.receiptPhysicalTopic(),
                    uuid(receipt.receiptResource().receiptTopicUuid()),
                    receipt.receiptPartition());
            producer.requireResourceGuard(physicalTarget);
            producer.requireResourceGuard(physicalReceipt);
            protection.requireCurrent(mapping, start);
            producer.initTransactions();
            protection.requireCurrent(mapping, start);
            producer.requireResourceGuard(physicalTarget);
            producer.requireResourceGuard(physicalReceipt);
            try {
                reader = new KafkaClientArtifactTargetReceiptReader(
                        config, mapping, protection, Duration.ofMillis(600), 8, 1 << 20);
            } catch (TargetSdkCleanupFailure failure) {
                readerOpening = failure;
                throw failure;
            }
            for (int i = 0; i < 8; i++) {
                final var turn = reader.runTurn();
                if (turn.status() == KafkaClientArtifactTargetReceiptReader.Status.PUBLISHED) {
                    final var observation = turn.observation();
                    protection.requireCurrent(mapping, observation.nextOffset());
                    assertArrayEquals(
                            mapping.canonicalBytes(), observation.mapping().canonicalBytes());
                    return observation.evidence();
                }
            }
            throw new IllegalStateException("bounded recovery-only receipt scan produced no positive observation");
        }

        void closeNative() {
            try {
                if (readerOpening != null) {
                    readerOpening.retryClose();
                }
                if (reader != null) {
                    reader.close();
                    assertTrue(reader.closeCompleted());
                }
            } finally {
                if (partial != null) {
                    partial.reconcile(TIMEOUT);
                    assertTrue(partial.resourcesTerminated());
                }
                if (producer != null) {
                    producer.closeGuardedResources(TIMEOUT);
                    assertTrue(producer.guardedResourcesTerminated());
                }
            }
        }
    }

    private record BrokerPermission(Admin setup, Admin authenticated, TargetKafkaReceiptMapping mapping) {
        byte[] inspect() {
            final var binding = mapping.admission().kafkaReceipt();
            final var target = mapping.admission().publication().physical();
            final String transaction =
                    new String(mapping.admission().channel().context().producerIdentity(), StandardCharsets.US_ASCII);
            try {
                final String cluster =
                        authenticated.describeCluster().clusterId().get(5, TimeUnit.SECONDS);
                assertEquals(binding.receiptResource().authenticatedClusterId(), cluster);
                final var topics = authenticated
                        .describeTopics(
                                List.of(binding.targetPhysicalTopic(), binding.receiptPhysicalTopic()),
                                new DescribeTopicsOptions().includeAuthorizedOperations(true))
                        .allTopicNames()
                        .get(5, TimeUnit.SECONDS);
                final var business = topics.get(binding.targetPhysicalTopic());
                final var receipt = topics.get(binding.receiptPhysicalTopic());
                assertEquals(uuid(target.resource().kafka().nativeTopicUuid()), business.topicId());
                assertEquals(uuid(binding.receiptResource().receiptTopicUuid()), receipt.topicId());
                assertTrue(business.partitions().stream()
                        .anyMatch(info -> info.partition() == target.physicalPartition()));
                assertTrue(
                        receipt.partitions().stream().anyMatch(info -> info.partition() == binding.receiptPartition()));
                assertEquals(Set.of(AclOperation.DESCRIBE), business.authorizedOperations());
                assertEquals(Set.of(AclOperation.DESCRIBE, AclOperation.READ), receipt.authorizedOperations());
                final var filter = new AclBindingFilter(
                        new ResourcePatternFilter(ResourceType.TRANSACTIONAL_ID, transaction, PatternType.MATCH),
                        new AccessControlEntryFilter(PRINCIPAL, null, AclOperation.ANY, AclPermissionType.ANY));
                assertEquals(
                        Set.of(
                                allow(ResourceType.TRANSACTIONAL_ID, transaction, AclOperation.DESCRIBE),
                                allow(ResourceType.TRANSACTIONAL_ID, transaction, AclOperation.WRITE)),
                        Set.copyOf(setup.describeAcls(filter).values().get(5, TimeUnit.SECONDS)));
                return CanonicalProtobuf.message(out -> {
                    CanonicalProtobuf.bytes(out, 1, Bytes.utf8(PRINCIPAL));
                    CanonicalProtobuf.bytes(out, 2, target.canonicalBytes());
                    CanonicalProtobuf.bytes(out, 3, binding.canonicalBytes());
                    CanonicalProtobuf.bytes(out, 4, Bytes.utf8(transaction));
                    CanonicalProtobuf.uint32(out, 5, TargetRecoveryCredentialAuthorization.OPERATIONS);
                });
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("recovery permission probe interrupted", interrupted);
            } catch (ExecutionException | java.util.concurrent.TimeoutException failure) {
                throw new IllegalStateException("recovery permission probe failed", failure);
            }
        }
    }

    private static SignedMaterial provision(
            OwnerIdentity owner,
            byte[] tenant,
            TargetKafkaReceiptMapping mapping,
            TargetKafkaReceiptMtlsFixture.Active active,
            BrokerPermission permission)
            throws Exception {
        final var clients =
                Path.of(System.getenv("NEREUS_DELAY_K2_TLS_DIRECTORY")).resolve("clients");
        final var ca = clients.resolve("ca.pem");
        final var root = Files.createDirectory(
                clients.resolve("recovery-material"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        final var resolver = new LocalBrokerMtlsResolver(
                root,
                ca,
                ca,
                MATERIAL_LIMITS,
                new LocalBrokerMtlsResolver.EndpointPolicy(Set.of(required("kafkaBootstrap")), Set.of()));
        final String id = UUID.randomUUID().toString().replace("-", "");
        final String version = UUID.randomUUID().toString().replace("-", "");
        final var material = Files.createDirectories(
                root.resolve(id).resolve(version),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        final var certFile = Files.copy(clients.resolve("recovery.pem"), material.resolve("client-cert-chain.pem"));
        final var keyFile = privateFile(
                material.resolve("client-key.pk8.pem"), Files.readAllBytes(clients.resolve("recovery.key")));
        final X509Certificate cert;
        try (var stream = Files.newInputStream(certFile)) {
            cert = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(stream);
        }
        final String principal = "User:" + cert.getSubjectX500Principal().getName();
        assertEquals(PRINCIPAL, principal);
        final byte[] probe = permission.inspect();
        final byte[] principalHash = Bytes.sha256(Bytes.utf8(principal));
        final byte[] fingerprint = Bytes.sha256(cert.getEncoded());
        final byte[] policy = resolver.tlsConfigurationDigest();
        final byte[] configuration = Bytes.sha256(active.protection().digest(), policy);
        final byte[] ref = Bytes.utf8("nd-local-mtls-v1://" + id + '/' + version);
        final byte[] refDigest = Bytes.sha256(ref);
        final byte[] bindingId = Bytes.sha256(Bytes.utf8("isolated recovery binding"), refDigest, principalHash);
        final var admitted = mapping.admission();
        final var receipt = admitted.kafkaReceipt();
        final long expiry = admitted.retryUntilEpochMs();
        final var verified = now();
        final byte[] scope = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.uint32(out, 1, 1);
            CanonicalProtobuf.bytes(out, 2, owner.deploymentId());
            CanonicalProtobuf.bytes(out, 3, configuration);
            CanonicalProtobuf.uint64Bits(out, 4, 1);
            CanonicalProtobuf.bytes(out, 5, tenant);
            CanonicalProtobuf.bytes(out, 6, admitted.channel().context().controlScopeRef());
            CanonicalProtobuf.bytes(out, 7, admitted.channel().canonicalBytes());
            CanonicalProtobuf.bytes(out, 8, admitted.publication().physical().canonicalBytes());
            CanonicalProtobuf.bytes(out, 9, Bytes.utf8(receipt.targetPhysicalTopic()));
            CanonicalProtobuf.bytes(out, 10, receipt.receiptResource().canonicalBytes());
            CanonicalProtobuf.bytes(out, 11, Bytes.utf8(receipt.receiptPhysicalTopic()));
            CanonicalProtobuf.uint32(out, 12, receipt.slotsPerShard());
            CanonicalProtobuf.uint32(out, 13, receipt.receiptPartition());
            CanonicalProtobuf.bytes(out, 14, admitted.channel().context().producerIdentity());
            CanonicalProtobuf.bytes(out, 15, Bytes.sha256(mapping.canonicalBytes()));
            CanonicalProtobuf.bytes(out, 16, bindingId);
            CanonicalProtobuf.uint64Bits(out, 17, 1);
            CanonicalProtobuf.bytes(out, 18, ref);
            CanonicalProtobuf.bytes(out, 19, refDigest);
            CanonicalProtobuf.bytes(out, 20, fingerprint);
            CanonicalProtobuf.bytes(out, 21, principalHash);
            CanonicalProtobuf.bytes(out, 22, policy);
            CanonicalProtobuf.bytes(out, 23, verified.canonicalBytes());
            CanonicalProtobuf.int64(out, 24, expiry);
        });
        final byte[] scopeDigest = Bytes.sha256(scope);
        final byte[] chain = Bytes.sha256(Bytes.lp32(cert.getEncoded()));
        final byte[] publicKey = Bytes.sha256(cert.getPublicKey().getEncoded());
        final byte[] key = Bytes.sha256(Files.readAllBytes(keyFile));
        final byte[] evidence = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.uint32(out, 1, 1);
            CanonicalProtobuf.bytes(out, 2, Bytes.hexToBytes(id));
            CanonicalProtobuf.bytes(out, 3, Bytes.hexToBytes(version));
            CanonicalProtobuf.bytes(out, 4, bindingId);
            CanonicalProtobuf.uint64Bits(out, 5, 1);
            CanonicalProtobuf.bytes(out, 6, refDigest);
            CanonicalProtobuf.bytes(out, 7, fingerprint);
            CanonicalProtobuf.bytes(out, 8, principalHash);
            CanonicalProtobuf.bytes(out, 9, chain);
            CanonicalProtobuf.bytes(out, 10, publicKey);
            CanonicalProtobuf.bytes(out, 11, key);
            CanonicalProtobuf.bytes(out, 12, policy);
            CanonicalProtobuf.bytes(out, 13, scopeDigest);
            CanonicalProtobuf.uint32(out, 14, TargetRecoveryCredentialAuthorization.OPERATIONS);
            CanonicalProtobuf.bytes(out, 15, Bytes.sha256(probe));
            CanonicalProtobuf.bytes(out, 16, probe);
        });
        final var evidenceFile = privateFile(
                material.resolve("target-recovery-verifier-evidence-" + Bytes.hex(scopeDigest) + ".bin"), evidence);
        final byte[] body = CanonicalProtobuf.message(out -> {
            out.writeBytes(scope);
            CanonicalProtobuf.bytes(out, 25, Bytes.sha256(evidence));
            CanonicalProtobuf.uint32(out, 26, TargetRecoveryCredentialAuthorization.OPERATIONS);
            CanonicalProtobuf.bytes(out, 27, Bytes.utf8(VERIFIER));
            CanonicalProtobuf.uint32(out, 28, 1);
            CanonicalProtobuf.uint32(out, 29, 1);
        });
        final byte[] digest = Bytes.sha256(Bytes.utf8("nereus-delay-target-recovery-credential\0"), body);
        final var signingKey = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final var signer = Signature.getInstance("Ed25519");
        signer.initSign(signingKey.getPrivate());
        signer.update(Bytes.sha256(
                Bytes.utf8("nereus-delay-target-recovery-credential-signature\0"), digest, Bytes.u32beBits(1)));
        final byte[] signature = signer.sign();
        final var authorization = TargetRecoveryCredentialAuthorization.decode(CanonicalProtobuf.message(out -> {
            out.writeBytes(body);
            CanonicalProtobuf.bytes(out, 30, digest);
            CanonicalProtobuf.bytes(out, 31, signature);
        }));
        final var authorizationFile =
                privateFile(material.resolve("authorization.bin"), authorization.canonicalBytes());
        final var lockFile = privateFile(material.resolve("retirement.lock"), new byte[] {1});
        final var inputs = List.of(certFile, keyFile, evidenceFile, authorizationFile);
        final var snapshot = inputs.stream()
                .map(TargetKafkaK2RecoveryCredentialFixture::attributes)
                .toList();
        final var keys =
                CredentialAttestationTrustSet.single(1, Bytes.utf8(VERIFIER), 1, signingKey.getPublic(), 0, expiry);
        final var retirement = FileChannel.open(lockFile, StandardOpenOption.WRITE);
        try {
            final var trust = new TargetRecoveryCredentialAuthorization.Trust(
                    owner.deploymentId(),
                    configuration,
                    1,
                    tenant,
                    keys,
                    Set.of(new TargetRecoveryCredentialAuthorization.Issuer(VERIFIER, 1, 1)),
                    requested ->
                            new VersionHold(retirement, authorization, requested, permission, probe, inputs, snapshot));
            return new SignedMaterial(resolver, authorization, authorizationFile, trust, retirement);
        } catch (RuntimeException | Error failure) {
            retirement.close();
            throw failure;
        }
    }

    private record SignedMaterial(
            LocalBrokerMtlsResolver resolver,
            TargetRecoveryCredentialAuthorization authorization,
            Path authorizationFile,
            TargetRecoveryCredentialAuthorization.Trust trust,
            FileChannel retirement)
            implements AutoCloseable {
        boolean retirementAvailable() {
            try (var lock = retirement.tryLock()) {
                return lock != null;
            } catch (OverlappingFileLockException held) {
                return false;
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        @Override
        public void close() throws IOException {
            if (!retirementAvailable()) {
                throw new IllegalStateException("the actual recovery material may still be in use");
            }
            retirement.close();
        }
    }

    private static final class VersionHold implements TargetRecoveryCredentialAuthorization.Hold {
        private final TargetRecoveryCredentialAuthorization authorization;
        private final BrokerPermission permission;
        private final byte[] probe;
        private final List<Path> files;
        private final List<BasicFileAttributes> snapshot;
        private final FileLock locked;

        VersionHold(
                FileChannel retirement,
                TargetRecoveryCredentialAuthorization original,
                TargetRecoveryCredentialAuthorization requested,
                BrokerPermission permission,
                byte[] probe,
                List<Path> files,
                List<BasicFileAttributes> snapshot) {
            assertArrayEquals(original.canonicalBytes(), requested.canonicalBytes());
            this.authorization = original;
            this.permission = permission;
            this.probe = probe;
            this.files = files;
            this.snapshot = snapshot;
            try {
                locked = retirement.tryLock();
                if (locked == null) {
                    throw new IllegalStateException("immutable recovery material owner is already held");
                }
                try {
                    requireCurrent();
                } catch (RuntimeException | Error failure) {
                    locked.release();
                    throw failure;
                }
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        @Override
        public byte[] authorizationDigest() {
            return authorization.digest();
        }

        @Override
        public byte[] evidenceDigest() {
            return authorization.evidenceDigest();
        }

        @Override
        public byte[] principalHash() {
            return authorization.principalHash();
        }

        @Override
        public long retainedUntilEpochMs() {
            return authorization.notAfterEpochMs();
        }

        @Override
        public void requireCurrent() {
            assertTrue(locked.isValid(), "actual material retention lock was lost");
            for (int i = 0; i < files.size(); i++) {
                final var expected = snapshot.get(i);
                final var actual = attributes(files.get(i));
                assertEquals(expected.fileKey(), actual.fileKey());
                assertEquals(expected.size(), actual.size());
                assertEquals(expected.lastModifiedTime(), actual.lastModifiedTime());
            }
            assertArrayEquals(probe, permission.inspect());
        }

        @Override
        public void close() {
            try {
                locked.release();
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
    }

    private static final class Funds implements AutoCloseable {
        private final SharedRocksDbResources resources;
        private final TargetDestinationSdkBudget budget;
        private final CapacityVector cost;
        private final WorkerNativeResourceLedger.Snapshot baseline;

        Funds(Path directory) {
            final var values = TargetWorkerRuntimeConfigTest.values(directory);
            values.put("worker.hardCap.OPEN_FILES", "512");
            values.put("worker.processOpenFiles", "512");
            values.put("worker.hardCap.BUFFERED_BYTES", Long.toString(16 * MIB));
            values.put("worker.hardCap.OTHER_NATIVE_BYTES", Long.toString(16 * MIB));
            values.put("worker.otherNativeBytes", Long.toString(16 * MIB));
            final long rss = Long.parseLong(values.get("worker.processRssBytes")) + 16 * MIB;
            values.put("worker.processRssBytes", Long.toString(rss));
            values.put("worker.cgroupBytes", Long.toString(rss + 64));
            final var worker = TargetWorkerRuntimeConfigLoader.load(values);
            final var envelope = worker.resources();
            final var observation = new WorkerRuntimeResourceObservation(
                    envelope.certifiedJvmHeapBytes(),
                    envelope.maxDirectMemoryBytes(),
                    1,
                    envelope.effectiveCgroupMemoryLimitBytes(),
                    envelope.maxProcessOpenFiles(),
                    envelope.maxFilesystemBytes(),
                    envelope.maxFilesystemBytes());
            final long[] sdk = new long[CapacityDimension.COUNT];
            sdk[CapacityDimension.OPEN_FILES.wireValue() - 1] = 96;
            sdk[CapacityDimension.ADAPTER_CONNECTIONS.wireValue() - 1] = 8;
            sdk[CapacityDimension.ADAPTER_PRODUCERS.wireValue() - 1] = 1;
            sdk[CapacityDimension.ADAPTER_THREADS.wireValue() - 1] = 8;
            sdk[CapacityDimension.BUFFERED_BYTES.wireValue() - 1] = 8 * MIB;
            sdk[CapacityDimension.OTHER_NATIVE_BYTES.wireValue() - 1] = MIB;
            cost = new CapacityVector(sdk);
            final long[] fixed = new long[CapacityDimension.COUNT];
            fixed[CapacityDimension.ADAPTER_PRODUCERS.wireValue() - 1] =
                    worker.systemWriter().writers();
            resources = new SharedRocksDbResources(worker.store(), envelope, observation);
            try {
                baseline = resources.nativeResourceLedger().snapshot();
                budget = new TargetDestinationSdkBudget(
                        worker,
                        List.of(),
                        new CapacityVector(fixed),
                        CapacityVector.empty(),
                        cost,
                        1,
                        worker.newWorkClasses(System::nanoTime),
                        resources);
            } catch (RuntimeException | Error failure) {
                resources.close();
                throw failure;
            }
        }

        @Override
        public void close() {
            resources.close();
        }
    }

    private static Path privateFile(Path file, byte[] contents) throws IOException {
        Files.createFile(file, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        return Files.write(file, contents);
    }

    private static BasicFileAttributes attributes(Path file) {
        try {
            return Files.readAttributes(file, BasicFileAttributes.class, java.nio.file.LinkOption.NOFOLLOW_LINKS);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static Uuid uuid(UUID value) {
        return new Uuid(value.getMostSignificantBits(), value.getLeastSignificantBits());
    }

    private static TrustedUtcIntervalEvidence now() {
        final long now = System.currentTimeMillis();
        return new TrustedUtcIntervalEvidence(
                now,
                now,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("isolated-k2-recovery-clock"),
                1,
                1,
                1,
                Bytes.sha256(Bytes.utf8("isolated k2 recovery time")),
                0,
                null);
    }
}
