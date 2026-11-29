package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.OxiaSyncOwnerLeaseBackend;
import com.nereusstream.delay.ownership.TargetCatalogRootAuthority;
import com.nereusstream.delay.ownership.TargetChannelControlMutationFactory;
import com.nereusstream.delay.ownership.TargetWorkerOxiaClientOwner;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.ChannelKind;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.CredentialUseKind;
import com.nereusstream.delay.protocol.CredentialUseLease;
import com.nereusstream.delay.protocol.DeliveryCapabilitySemantic;
import com.nereusstream.delay.protocol.KafkaBrokerResourceIdentity;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.TargetChannelControlRequest;
import com.nereusstream.delay.protocol.TargetChannelIdentity;
import com.nereusstream.delay.protocol.TargetKafkaReceiptControlArtifact;
import com.nereusstream.delay.protocol.TargetKafkaReceiptManagementImage;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.SharedRocksDbResources;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetReceiptManagement;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import io.oxia.client.api.OxiaClientBuilder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.errors.SecurityDisabledException;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** An original pre-guard writer leaves the legacy Root; only the current signed ADOPT path can open it. */
@Tag("real-service")
class TargetKafkaLegacyCatalogUpgradeRealTest {
    @TempDir
    Path directory;

    @Test
    void adoptsNonemptyOriginalCatalogFromSeparateLegacyWriter() throws Exception {
        TargetBaselinePublicationRealKafkaTest.requireSdk();
        final String legacyClasspath = System.getenv("NEREUS_DELAY_K2_LEGACY_CATALOG_CLASSPATH");
        assertNotNull(legacyClasspath, "requires the compiled historical writer classpath file");
        final String endpoint = System.getenv("NEREUS_DELAY_OXIA_ENDPOINT");
        assertNotNull(endpoint, "requires the isolated real Oxia endpoint");
        final String bootstrap = required("kafkaBootstrap");
        final String prefix = "k2-legacy-catalog/" + UUID.randomUUID();
        final String rootKey = prefix + "/target-kafka-receipt-storage";
        final String receiptTopic = required("kafkaTargetTopic") + "-receipt";
        final boolean verifyV6 = "1".equals(System.getenv("NEREUS_DELAY_K2_VERIFY_V6"));
        final long retryUntil =
                System.currentTimeMillis() + Duration.ofMinutes(4).toMillis();
        final var material = verifyV6
                ? new TargetProtocolStoreTestFixture(retryUntil, retryUntil)
                : new TargetProtocolStoreTestFixture();
        final var controlKeys = verifyV6
                ? material.keys
                : KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final Path inputs = directory.toRealPath();
        final var tls = TargetKafkaReceiptMtlsFixture.configured(bootstrap);
        assertTrue(!verifyV6 || tls != null, "v6 requires the isolated Kafka mTLS cluster");
        final var connection = tls == null ? Map.<String, Object>of("bootstrap.servers", bootstrap) : tls.bootstrap();
        try (var source = new TargetBaselineKafkaBroker(
                        bootstrap,
                        required("kafkaSourceTopic"),
                        required("kafkaTargetTopic"),
                        material.scope.shard(),
                        connection);
                var admin = Admin.create(connection);
                var inspector = TargetKafkaLegacyCatalogFixture.connect(endpoint, prefix + "/inspector");
                var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(
                        ShardStoreConfig.defaults(inputs.resolve("ledger")));
                var io = new ThreadPoolExecutor(
                        1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(4), new ThreadPoolExecutor.AbortPolicy())) {
            final byte[] deploymentRoot = Bytes.sha256(Bytes.utf8(prefix + "/deployment"));
            final var artifact = management(
                    source,
                    admin,
                    tls == null ? connection : tls.manager(),
                    receiptTopic,
                    prefix,
                    controlKeys,
                    inspector,
                    material,
                    deploymentRoot,
                    false,
                    tls != null,
                    verifyV6);
            assertNull(inspector.client().get(rootKey));
            assertNull(inspector.client().get(rootKey + "-guard"));
            writeLegacyInputs(inputs, artifact, controlKeys.getPublic().getEncoded());
            runLegacyWriter(endpoint, prefix, inputs, legacyClasspath);

            final var legacy = Files.readAllLines(inputs.resolve("legacy-root.txt"));
            final var original = inspector.client().get(rootKey);
            assertNotNull(original);
            assertEquals(rootKey, legacy.get(0));
            assertEquals(Long.parseLong(legacy.get(1)), original.version().versionId());
            assertEquals(legacy.get(2), Bytes.hex(Bytes.sha256(original.value())));
            assertNull(inspector.client().get(rootKey + "-guard"));
            final var management = TargetKafkaReceiptManagementImage.decode(artifact.image());

            final var signed = withManaged(endpoint, prefix + "/adopter", resources, io, handle -> {
                final var actor = new ControlAuthorizationContext(
                        Bytes.sha256(Bytes.utf8(prefix + "/adopt-operator")),
                        TargetKafkaLegacyCatalogFixture.ROLES,
                        TargetKafkaLegacyCatalogFixture.actor(artifact).tenantResourceScopeHash());
                final var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
                final var purpose = TargetCatalogRootAuthority.Purpose.ADOPT_EXISTING_CATALOG_ROOT_GUARD;
                final var scope = new TargetCatalogRootAuthority.Scope(
                        handle.backend().requireOriginalStorageNamespaceBinding(),
                        prefix,
                        rootKey,
                        rootKey + "-guard",
                        management.deploymentRootDigest(),
                        TargetKafkaLegacyCatalogFixture.LIMITS,
                        Bytes.sha256(Bytes.utf8(prefix + "/allocation")),
                        Bytes.sha256(Bytes.utf8(prefix + "/nonce")));
                final var issuer = AuthorIdentity.control(
                        actor.actorIdHash(), actor.roleSet().digest(), actor.tenantResourceScopeHash());
                final var policy = new TargetCatalogRootAuthority.Policy(
                        purpose,
                        scope,
                        issuer,
                        1,
                        1,
                        actor.actorIdHash(),
                        actor.roleSet().digest(),
                        actor.tenantResourceScopeHash(),
                        new byte[64]);
                final var signer = Signature.getInstance("Ed25519");
                signer.initSign(keys.getPrivate());
                signer.update(policy.signingBytes());
                final var approval = new TargetCatalogRootAuthority.Policy(
                        purpose,
                        scope,
                        issuer,
                        1,
                        1,
                        actor.actorIdHash(),
                        actor.roleSet().digest(),
                        actor.tenantResourceScopeHash(),
                        signer.sign());
                final var authority = new TargetCatalogRootAuthority(List.of(new TargetCatalogRootAuthority.Pin(
                        purpose, scope.deploymentRoot(), issuer, 1, keys.getPublic())));
                final var catalog = catalog(handle, prefix, inputs, artifact, controlKeys.getPublic(), authority);
                final var preReady = assertThrows(
                        RuntimeException.class, () -> catalog.requireReadyRoot(management.deploymentRootDigest()));
                assertTrue(preReady.getMessage().contains("guard"));
                assertThrows(RuntimeException.class, () -> catalog.findManagement(management.topic()));
                assertEquals(
                        original.version().versionId(),
                        inspector.client().get(rootKey).version().versionId());
                assertNull(inspector.client().get(rootKey + "-guard"));

                final var adoption = new Adoption(approval, actor, authority, handle.sessionIdentity());
                initialize(catalog, adoption, handle);
                requireSameManagement(catalog, management, artifact, legacy.get(3));
                return adoption;
            });
            final var ready = inspector.client().get(rootKey);
            final var guard = inspector.client().get(rootKey + "-guard");
            assertNotNull(ready);
            assertNotNull(guard);
            assertTrue(ready.version().versionId() > original.version().versionId());
            assertTrue(ready.version().sessionId().isEmpty());
            assertTrue(guard.version().sessionId().isEmpty());
            assertTrue(ready.value().length + guard.value().length
                    < TargetKafkaLegacyCatalogFixture.LIMITS.physicalBytes());

            withManaged(endpoint, prefix + "/reopened", resources, io, handle -> {
                assertFalse(java.util.Arrays.equals(signed.session(), handle.sessionIdentity()));
                assertNotEquals(legacy.get(4), Bytes.hex(Bytes.sha256(handle.sessionIdentity())));
                final var catalog =
                        catalog(handle, prefix, inputs, artifact, controlKeys.getPublic(), signed.authority());
                requireSameManagement(catalog, management, artifact, legacy.get(3));
                initialize(catalog, signed, handle);
                requireSameManagement(catalog, management, artifact, legacy.get(3));
                return null;
            });
            assertEquals(
                    ready.version().versionId(),
                    inspector.client().get(rootKey).version().versionId());
            assertEquals(
                    guard.version().versionId(),
                    inspector.client().get(rootKey + "-guard").version().versionId());
            assertArrayEquals(ready.value(), inspector.client().get(rootKey).value());
            assertArrayEquals(
                    guard.value(), inspector.client().get(rootKey + "-guard").value());
            System.out.printf(
                    "K2 LEGACY Catalog adoption: root key=%s legacy version=%d digest=%s "
                            + "ready root/guard version=%d/%d; original INSTALLING, second session unchanged%n",
                    rootKey,
                    original.version().versionId(),
                    legacy.get(2),
                    ready.version().versionId(),
                    guard.version().versionId());
            if (tls == null) {
                observeNextManagementPrerequisite(admin, management.physicalTopic());
                return;
            }
            if (verifyV6) {
                final var receipt = createReceiptTopic(
                        admin,
                        receiptTopic + "-active",
                        Math.addExact(material.scope.shard().partition(), 1));
                TargetKafkaReceiptV6Fixture.verify(
                        tls,
                        admin,
                        inspector,
                        receipt,
                        endpoint,
                        prefix,
                        inputs,
                        artifact,
                        material,
                        signed.authority(),
                        resources,
                        io);
                return;
            }
            final var next = management(
                    source,
                    admin,
                    tls.manager(),
                    receiptTopic + "-active",
                    prefix,
                    controlKeys,
                    inspector,
                    material,
                    deploymentRoot,
                    true,
                    true,
                    false);
            tls.prepareAdmin(
                    admin,
                    TargetKafkaReceiptManagementImage.decode(next.image()).physicalTopic());
            final var active = withManaged(
                    endpoint,
                    prefix + "/establish",
                    resources,
                    io,
                    handle -> tls.establish(
                            handle,
                            prefix,
                            inputs,
                            artifact,
                            next,
                            controlKeys,
                            signed.authority(),
                            required("kafkaTargetTopic"),
                            io));
            withManaged(endpoint, prefix + "/active-observer", resources, io, handle -> {
                tls.requireActive(handle, prefix, inputs, artifact, next, controlKeys, signed.authority(), active);
                return null;
            });
        }
    }

    private static void observeNextManagementPrerequisite(Admin admin, String receiptTopic) throws Exception {
        final var filter = new AclBindingFilter(
                new ResourcePatternFilter(ResourceType.TOPIC, receiptTopic, PatternType.MATCH),
                AccessControlEntryFilter.ANY);
        try {
            admin.describeAcls(filter).values().get(10, TimeUnit.SECONDS);
            System.out.println("K2 next management prerequisite: exact receipt-topic ACLs are observable");
        } catch (ExecutionException failure) {
            if (!(failure.getCause() instanceof SecurityDisabledException)) {
                throw failure;
            }
            System.out.println("K2 next management prerequisite: Broker DescribeAcls returned SECURITY_DISABLED");
        }
    }

    private static TargetKafkaReceiptControlArtifact management(
            TargetBaselineKafkaBroker source,
            Admin admin,
            Map<String, Object> manager,
            String receiptTopic,
            String prefix,
            java.security.KeyPair keys,
            OxiaSyncOwnerLeaseBackend.ClientHandle registry,
            TargetProtocolStoreTestFixture fixture,
            byte[] deploymentRoot,
            boolean activeTopic,
            boolean mtls,
            boolean reuseActor)
            throws Exception {
        final int partitions = activeTopic ? Math.addExact(fixture.scope.shard().partition(), 1) : 1;
        final var provisioned = createReceiptTopic(admin, receiptTopic, partitions);
        final var receipt = provisioned.resource();
        final var capability = provisioned.capability();
        final var profiles =
                TargetBaselinePublicationFixture.queueProfiles(source.target(), fixture.scope.shard(), capability);
        final var context = new TargetChannelIdentity.Context(
                fixture.scope.shard(),
                source.target().id(),
                new TargetKeyCodec.Domain(0, 1),
                TargetProtocolStoreTestFixture.bytes(16, 0x73),
                profiles.dispatch().digest(),
                profiles.controls().digest(),
                ChannelKind.KAFKA_TRANSACTIONAL_RECEIPT,
                0,
                1,
                1L,
                Bytes.sha256(receipt.canonicalBytes()));
        final long now = System.currentTimeMillis();
        final long until = now + Duration.ofMinutes(5).toMillis();
        final byte[] fingerprint = KafkaClientArtifactTargetReceiptManagement.configurationFingerprint(manager);
        final var lease = new CredentialUseLease(
                profiles.destination().ref(),
                CredentialUseKind.DESTINATION_CHANNEL,
                context.credentialHolderScope(),
                1,
                Bytes.sha256(fingerprint, context.credentialHolderScope()),
                fingerprint,
                TargetBaselinePublicationFixture.clock(now),
                until,
                1);
        final var actor = new ControlAuthorizationContext(
                reuseActor ? fixture.actor.actorIdHash() : Bytes.sha256(Bytes.utf8(prefix + "/legacy-operator")),
                TargetKafkaLegacyCatalogFixture.ROLES,
                fixture.actor.tenantResourceScopeHash());
        final var request = TargetChannelControlRequest.create(
                new TargetChannelIdentity(context, lease),
                new OwnerIdentity(
                        TargetProtocolStoreTestFixture.bytes(16, 0x74),
                        TargetProtocolStoreTestFixture.bytes(16, 0x75),
                        1,
                        Bytes.sha256(context.canonicalBytes())));
        final var prepared = new TargetChannelControlMutationFactory(1, keys.getPrivate(), 1, 1 << 20)
                .prepare(
                        Bytes.sha256(Bytes.utf8(prefix + "/management/" + receiptTopic)),
                        request,
                        actor,
                        TargetBaselinePublicationFixture.scopeProof(fixture),
                        until,
                        until);
        TargetKafkaLegacyCatalogFixture.registrations(registry, prefix).register(prepared.control());
        final var at = source.append(prepared.mutation());
        source.requireOriginal(prepared.mutation(), at);
        final var deployment = new TargetKafkaReceiptManagementImage(
                receipt,
                receiptTopic,
                profiles.capability(),
                context.controlScopeRef(),
                TargetProtocolStoreTestFixture.bytes(16, activeTopic ? 0x77 : 0x76),
                List.of(mtls ? TargetKafkaReceiptMtlsFixture.MANAGER : "User:catalog-test-manager"),
                List.of(mtls ? TargetKafkaReceiptMtlsFixture.WORKER : "User:catalog-test-worker"),
                deploymentRoot,
                fingerprint,
                Bytes.sha256(
                        receipt.canonicalBytes(),
                        at.canonicalBytes(),
                        prepared.control().canonicalBytes()));
        return TargetKafkaReceiptControlArtifact.signManagement(deployment, prepared.control(), at, keys.getPrivate());
    }

    record ReceiptTopic(String name, BrokerResourceIdentity resource, DeliveryCapabilitySemantic capability) {}

    static ReceiptTopic createReceiptTopic(Admin admin, String receiptTopic, int partitions) throws Exception {
        final var receiptConfiguration = Map.of(
                "cleanup.policy", "delete", "message.timestamp.type", "LogAppendTime", "min.insync.replicas", "2");
        admin.createTopics(List.of(new NewTopic(receiptTopic, partitions, (short) 3).configs(receiptConfiguration)))
                .all()
                .get(20, TimeUnit.SECONDS);
        final String cluster = admin.describeCluster().clusterId().get(10, TimeUnit.SECONDS);
        final var topic = admin.describeTopics(List.of(receiptTopic))
                .allTopicNames()
                .get(10, TimeUnit.SECONDS)
                .get(receiptTopic);
        assertEquals(partitions, topic.partitions().size());
        assertEquals(3, topic.partitions().getFirst().replicas().size());
        final var topicId = new UUID(
                topic.topicId().getMostSignificantBits(), topic.topicId().getLeastSignificantBits());
        final var receipt = BrokerResourceIdentity.kafka(new KafkaBrokerResourceIdentity(cluster, topicId));
        final var original = DeliveryCapabilitySemantic.decode(
                TargetBaselinePublicationFixture.vector("target-compatibility", "kafka.receipt.capability"));
        final var capability = new DeliveryCapabilitySemantic(
                original.adapterKind(),
                original.outcomeCapability(),
                original.timingCapabilityBits(),
                receipt,
                partitions,
                original.minimumEvidenceRetentionMs(),
                original.minimumDedupHorizonMs(),
                original.maximumCertifiedProducerKeys(),
                original.brokerPrerequisiteDigest(),
                original.sourceLockDigest(),
                original.adapterConformanceVersion(),
                original.rejectionClassifierVersion());
        return new ReceiptTopic(receiptTopic, receipt, capability);
    }

    private static void writeLegacyInputs(Path directory, TargetKafkaReceiptControlArtifact artifact, byte[] publicKey)
            throws Exception {
        final var image = TargetKafkaReceiptManagementImage.decode(artifact.image());
        final var actor = TargetKafkaLegacyCatalogFixture.actor(artifact);
        Files.write(directory.resolve("management.artifact"), artifact.canonicalBytes());
        Files.write(directory.resolve("control.pub"), publicKey);
        final var imageFile = Files.write(directory.resolve("management.image"), artifact.image());
        final var exactAction = Files.writeString(
                directory.resolve("begin.properties"),
                "roles=PLATFORM_OPERATOR,TENANT_POLICY_ADMINISTRATOR\n"
                        + "actorIdHash=" + Bytes.hex(actor.actorIdHash()) + "\n"
                        + "tenantResourceScopeHash=" + Bytes.hex(actor.tenantResourceScopeHash()) + "\n"
                        + "managementImageFile=" + imageFile + "\n"
                        + "topicIdentityDigest=" + Bytes.hex(image.topicIdentity()) + "\n"
                        + "actions=BEGIN_INSTALLATION\n");
        Files.writeString(
                directory.resolve("current.properties"),
                "policy.version=1\npolicy.maximumInputBytes=32768\npolicy.entries=1\npolicy.0.inputFile=" + exactAction
                        + "\n");
    }

    private static void runLegacyWriter(String endpoint, String prefix, Path inputs, String legacyClasspath)
            throws Exception {
        final var java = Path.of(System.getProperty("java.home"), "bin", "java");
        final var child = new ProcessBuilder(
                        java.toString(),
                        "-cp",
                        Files.readString(Path.of(legacyClasspath)),
                        TargetKafkaLegacyCatalogFixture.class.getName(),
                        endpoint,
                        prefix,
                        inputs.toString())
                .redirectErrorStream(true)
                .redirectOutput(inputs.resolve("legacy-writer.log").toFile())
                .start();
        try {
            assertTrue(child.waitFor(45, TimeUnit.SECONDS), "historical writer did not exit");
            if (child.exitValue() != 0) {
                final String diagnostic = Files.readString(inputs.resolve("legacy-writer.log"));
                throw new IllegalStateException(
                        "historical writer failed\n" + diagnostic.substring(Math.max(0, diagnostic.length() - 8192)));
            }
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
            }
        }
    }

    private static OxiaSyncTargetKafkaReceiptProtectionCatalog catalog(
            OxiaSyncOwnerLeaseBackend.ClientHandle handle,
            String prefix,
            Path inputs,
            TargetKafkaReceiptControlArtifact artifact,
            java.security.PublicKey key,
            TargetCatalogRootAuthority authority)
            throws Exception {
        return new OxiaSyncTargetKafkaReceiptProtectionCatalog(
                handle,
                prefix,
                TargetKafkaLegacyCatalogFixture.trust(handle, prefix, inputs, artifact, key),
                TargetKafkaLegacyCatalogFixture.LIMITS,
                authority);
    }

    private static void initialize(
            OxiaSyncTargetKafkaReceiptProtectionCatalog catalog,
            Adoption adoption,
            OxiaSyncOwnerLeaseBackend.ClientHandle handle) {
        final Runnable current = handle.backend()::assertConnectedSession;
        final var policy = adoption.policy();
        final var reads = new BoundedReadBudget(
                128,
                OxiaSyncTargetKafkaReceiptProtectionCatalog.closureInputWindowBytes(),
                Duration.ofSeconds(30).toNanos(),
                System::nanoTime);
        catalog.initializeRoot(
                policy,
                policy.scope().deploymentRoot(),
                () -> TargetKafkaLegacyCatalogFixture.snapshot(
                        adoption.actor(), policy.policyVersion(), policy.digest(), current),
                null,
                reads,
                current);
    }

    private static void requireSameManagement(
            OxiaSyncTargetKafkaReceiptProtectionCatalog catalog,
            TargetKafkaReceiptManagementImage deployment,
            TargetKafkaReceiptControlArtifact artifact,
            String installationDigest) {
        catalog.requireReadyRoot(deployment.deploymentRootDigest());
        final var current = catalog.management(deployment.topic());
        assertArrayEquals(artifact.canonicalBytes(), current.artifact().canonicalBytes());
        assertEquals(OxiaSyncTargetKafkaReceiptProtectionCatalog.INSTALLING, current.state());
        assertEquals(1, current.revision());
        assertEquals(installationDigest, Bytes.hex(Bytes.sha256(current.installationId())));
        assertEquals(0, current.policy().length);
        final var repeated = catalog.beginManagement(artifact);
        assertFalse(repeated.fresh());
        assertThrows(IllegalStateException.class, () -> catalog.activateManagement(repeated, new byte[0]));
    }

    private record Adoption(
            TargetCatalogRootAuthority.Policy policy,
            ControlAuthorizationContext actor,
            TargetCatalogRootAuthority authority,
            byte[] session) {}

    interface ManagedAction<T> {
        T run(OxiaSyncOwnerLeaseBackend.ClientHandle handle) throws Exception;
    }

    static <T> T withManaged(
            String endpoint,
            String prefix,
            SharedRocksDbResources resources,
            ThreadPoolExecutor io,
            ManagedAction<T> action)
            throws Exception {
        final var owner = TargetWorkerOxiaClientOwner.open(
                OxiaClientBuilder.create(endpoint)
                        .namespace("default")
                        .clientIdentifier("k2-catalog-upgrade")
                        .sessionTimeout(Duration.ofSeconds(15))
                        .requestTimeout(Duration.ofSeconds(5)),
                io,
                resources,
                prefix,
                8 << 20,
                Duration.ofSeconds(10),
                resources::requireRuntimeBusinessAdmission);
        try {
            owner.clientReady().get(15, TimeUnit.SECONDS);
            return action.run(OxiaSyncOwnerLeaseBackend.fromOwnedClient(owner, prefix));
        } finally {
            owner.requestClose();
            final long start = System.nanoTime();
            while (!owner.cleanupComplete() && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(20)) {
                owner.retryCleanup();
                TimeUnit.MILLISECONDS.sleep(20);
            }
            assertTrue(owner.cleanupComplete(), "managed Oxia client did not terminate");
            assertTrue(
                    owner.firstFailure().isEmpty(), () -> owner.firstFailure().toString());
        }
    }
}
