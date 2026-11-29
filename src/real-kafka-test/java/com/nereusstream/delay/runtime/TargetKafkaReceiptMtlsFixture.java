package com.nereusstream.delay.runtime;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.OxiaSyncOwnerLeaseBackend;
import com.nereusstream.delay.ownership.TargetCatalogRootAuthority;
import com.nereusstream.delay.ownership.TargetReceiptCurrentManagement;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.KafkaReceiptSlotResource;
import com.nereusstream.delay.protocol.PreparedControlOperation;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.TargetChannelControlRequest;
import com.nereusstream.delay.protocol.TargetKafkaReceiptBinding;
import com.nereusstream.delay.protocol.TargetKafkaReceiptControlArtifact;
import com.nereusstream.delay.protocol.TargetKafkaReceiptManagementImage;
import com.nereusstream.delay.protocol.TargetKafkaReceiptProtection;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetReceiptAnchor;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetReceiptManagement;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.AlterConfigsOptions;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.Resource;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;

record TargetKafkaReceiptMtlsFixture(
        Map<String, Object> bootstrap, Map<String, Object> manager, Map<String, Object> worker) {
    static final String MANAGER = "User:CN=k2-manager";
    static final String WORKER = "User:CN=k2-worker";

    Map<String, Object> recovery() throws Exception {
        final var directory =
                Path.of(System.getenv("NEREUS_DELAY_K2_TLS_DIRECTORY")).resolve("clients");
        return configuration(directory, (String) worker.get("bootstrap.servers"), "recovery");
    }

    private static final Duration DEADLINE = Duration.ofSeconds(12);
    private static final Set<AclOperation> WORKER_ALLOWED =
            Set.of(AclOperation.DESCRIBE, AclOperation.READ, AclOperation.WRITE);
    private static final Set<AclOperation> WORKER_DENIED =
            Set.of(AclOperation.CREATE, AclOperation.DELETE, AclOperation.ALTER, AclOperation.ALTER_CONFIGS);
    private static final Map<String, String> POLICY = Map.of(
            "cleanup.policy", "delete",
            "retention.ms", "-1",
            "retention.bytes", "-1",
            "message.timestamp.type", "LogAppendTime",
            "unclean.leader.election.enable", "false");

    static TargetKafkaReceiptMtlsFixture configured(String brokers) throws Exception {
        if (!"1".equals(System.getenv("NEREUS_DELAY_K2_MANAGEMENT_MTLS"))) {
            return null;
        }
        final var directory =
                Path.of(System.getenv("NEREUS_DELAY_K2_TLS_DIRECTORY")).resolve("clients");
        return new TargetKafkaReceiptMtlsFixture(
                configuration(directory, brokers, "bootstrap"),
                configuration(directory, brokers, "manager"),
                configuration(directory, brokers, "worker"));
    }

    private static Map<String, Object> configuration(Path directory, String brokers, String identity) throws Exception {
        return Map.of(
                "bootstrap.servers", brokers,
                "security.protocol", "SSL",
                "ssl.keystore.type", "PEM",
                "ssl.keystore.key", Files.readString(directory.resolve(identity + ".key")),
                "ssl.keystore.certificate.chain", Files.readString(directory.resolve(identity + ".pem")),
                "ssl.truststore.type", "PEM",
                "ssl.truststore.certificates", Files.readString(directory.resolve("ca.pem")),
                "ssl.endpoint.identification.algorithm", "https",
                "enable.metrics.push", "false",
                "request.timeout.ms", "10000");
    }

    void prepareAdmin(Admin bootstrapAdmin, String topic) throws Exception {
        final var cluster = new ResourcePattern(ResourceType.CLUSTER, Resource.CLUSTER_NAME, PatternType.LITERAL);
        final var exactTopic = new ResourcePattern(ResourceType.TOPIC, topic, PatternType.LITERAL);
        bootstrapAdmin
                .createAcls(List.of(
                        allowed(cluster, AclOperation.DESCRIBE),
                        allowed(cluster, AclOperation.ALTER),
                        allowed(exactTopic, AclOperation.DESCRIBE),
                        allowed(exactTopic, AclOperation.DESCRIBE_CONFIGS),
                        allowed(exactTopic, AclOperation.ALTER_CONFIGS)))
                .all()
                .get(20, TimeUnit.SECONDS);
        final var config = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        final var observed =
                bootstrapAdmin.describeConfigs(List.of(config)).all().get(10, TimeUnit.SECONDS);
        assertTrue(!"-1".equals(observed.get(config).get("retention.ms").value()));
        assertTrue(workerAcls(bootstrapAdmin, topic).isEmpty());
    }

    private static AclBinding allowed(ResourcePattern resource, AclOperation action) {
        return new AclBinding(resource, new AccessControlEntry(MANAGER, "*", action, AclPermissionType.ALLOW));
    }

    record Active(TargetKafkaReceiptControlArtifact protection, TargetKafkaReceiptBinding binding) {}

    Active establish(
            OxiaSyncOwnerLeaseBackend.ClientHandle handle,
            String prefix,
            Path directory,
            TargetKafkaReceiptControlArtifact legacy,
            TargetKafkaReceiptControlArtifact next,
            KeyPair keys,
            TargetCatalogRootAuthority rootAuthority,
            String businessTopic,
            ThreadPoolExecutor io)
            throws Exception {
        final var image = TargetKafkaReceiptManagementImage.decode(next.image());
        final var context = ((TargetChannelControlRequest)
                        next.control().request().branch())
                .channel()
                .context();
        final var kafka = image.topic().kafka();
        final var resource = new KafkaReceiptSlotResource(
                kafka.authenticatedClusterId(),
                kafka.nativeTopicUuid(),
                context.sourceShard().routeIncarnation(),
                context.sourceShard().partition(),
                0,
                1);
        final int partition = context.sourceShard().partition();
        final var scope = new KafkaClientArtifactTargetReceiptManagement.Scope(
                resource,
                image.physicalTopic(),
                1,
                partition,
                context.evidenceGeneration(),
                image.capability().ref(),
                context.controlScopeRef());
        final var managed = openManager(image, keys);
        try (managed;
                var admin = Admin.create(manager);
                var workerAdmin = Admin.create(worker)) {
            final var original = attached(handle, prefix, directory, legacy, next, keys, rootAuthority, managed);
            original.catalog().requireReadyRoot(image.deploymentRootDigest());
            assertTrue(original.catalog().findManagement(image.topic()).isEmpty());
            final var protection = managed.establish(
                            scope,
                            next.control(),
                            next.authorizedAt(),
                            keys.getPrivate(),
                            original.trust(),
                            original.catalog(),
                            io)
                    .get(35, TimeUnit.SECONDS);
            assertBroker(admin, workerAdmin, image, partition);
            final var active = anchor(managed, original, protection, keys, businessTopic, io);
            assertEquals(0, active.binding().scanStartOffset());
            return active;
        } finally {
            assertTrue(managed.resourcesTerminated(), "guarded manager native resources did not exit");
        }
    }

    Active anchor(
            KafkaClientArtifactTargetReceiptManagement managed,
            Attached original,
            TargetKafkaReceiptControlArtifact protection,
            KeyPair keys,
            String businessTopic,
            ThreadPoolExecutor io)
            throws Exception {
        final var pinned = protection.protection();
        final byte[] sdk = Bytes.sha256(
                Files.readAllBytes(Path.of(TargetBaselinePublicationRealKafkaTest.required("kafkaClientJar"))));
        final var sample = KafkaClientArtifactTargetReceiptAnchor.sample(
                        worker,
                        pinned.resource(),
                        pinned.physicalTopic(),
                        pinned.physicalPartition(),
                        protection(original.catalog(), protection, sdk),
                        Duration.ofSeconds(5),
                        io)
                .get(25, TimeUnit.SECONDS)
                .orElseThrow(() -> new IllegalStateException("guarded empty-end fetch supplied no anchor"));
        final var binding = managed.anchorPublisher(
                        protection, keys.getPrivate(), original.trust(), original.catalog(), io)
                .publish(sample, businessTopic)
                .get(35, TimeUnit.SECONDS);
        assertArrayEquals(sample.digest(), binding.scanObservationDigest());
        assertArrayEquals(protection.digest(), binding.retentionProtectionDigest());
        return new Active(protection, binding);
    }

    void requireActive(
            OxiaSyncOwnerLeaseBackend.ClientHandle handle,
            String prefix,
            Path directory,
            TargetKafkaReceiptControlArtifact legacy,
            TargetKafkaReceiptControlArtifact next,
            KeyPair keys,
            TargetCatalogRootAuthority rootAuthority,
            Active active)
            throws Exception {
        final var image = TargetKafkaReceiptManagementImage.decode(next.image());
        final var legacyImage = TargetKafkaReceiptManagementImage.decode(legacy.image());
        try (var managed = openManager(image, keys)) {
            final var original = attached(handle, prefix, directory, legacy, next, keys, rootAuthority, managed);
            final var catalog = original.catalog();
            catalog.requireReadyRoot(image.deploymentRootDigest());
            final var old = catalog.management(legacyImage.topic());
            assertEquals(OxiaSyncTargetKafkaReceiptProtectionCatalog.INSTALLING, old.state());
            assertArrayEquals(legacy.canonicalBytes(), old.artifact().canonicalBytes());
            final var current = catalog.management(image.topic());
            assertEquals(OxiaSyncTargetKafkaReceiptProtectionCatalog.ACTIVE, current.state());
            assertArrayEquals(next.canonicalBytes(), current.artifact().canonicalBytes());
            assertArrayEquals(active.protection().protection().brokerPolicyImage(), current.policy());
            final var signed = catalog.requireAnchor(active.protection(), active.binding());
            assertTrue(signed.verifySignature(keys.getPublic()));
            System.out.printf(
                    "K2 mTLS management: manager=%s worker=%s topic=%s partition=%d independent ACTIVE "
                            + "revision=%d worker ACLs=7 configs=5 denial=TOPIC_AUTHORIZATION_FAILED "
                            + "protection=%s anchor=%s offset=%d%n",
                    MANAGER,
                    WORKER,
                    image.topic().kafka().nativeTopicUuid(),
                    active.binding().receiptPartition(),
                    current.revision(),
                    Bytes.hex(active.protection().digest()),
                    Bytes.hex(signed.digest()),
                    active.binding().scanStartOffset());
        }
    }

    KafkaClientArtifactTargetReceiptManagement openManager(TargetKafkaReceiptManagementImage image, KeyPair keys) {
        return KafkaClientArtifactTargetReceiptManagement.open(manager, image, keys.getPrivate(), DEADLINE, 32, 3);
    }

    private static void assertBroker(
            Admin manager, Admin worker, TargetKafkaReceiptManagementImage image, int partition) throws Exception {
        final String topic = image.physicalTopic();
        final var kafka = image.topic().kafka();
        final var actual = worker.describeTopics(List.of(topic))
                .allTopicNames()
                .get(10, TimeUnit.SECONDS)
                .get(topic);
        assertEquals(
                new Uuid(
                        kafka.nativeTopicUuid().getMostSignificantBits(),
                        kafka.nativeTopicUuid().getLeastSignificantBits()),
                actual.topicId());
        assertTrue(actual.partitions().stream().anyMatch(info -> info.partition() == partition));
        final var config = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        final var current = manager.describeConfigs(List.of(config))
                .all()
                .get(10, TimeUnit.SECONDS)
                .get(config);
        POLICY.forEach((name, value) -> assertEquals(value, current.get(name).value(), name));
        final var workerAcls = workerAcls(manager, topic);
        assertEquals(7, workerAcls.size());
        assertTrue(workerAcls.stream()
                .allMatch(binding ->
                        binding.pattern().equals(new ResourcePattern(ResourceType.TOPIC, topic, PatternType.LITERAL))
                                && "*".equals(binding.entry().host())));
        assertEquals(WORKER_ALLOWED, operations(workerAcls, AclPermissionType.ALLOW));
        assertEquals(WORKER_DENIED, operations(workerAcls, AclPermissionType.DENY));
        final var denied = worker.incrementalAlterConfigs(
                Map.of(
                        config,
                        List.of(new AlterConfigOp(new ConfigEntry("retention.ms", "-1"), AlterConfigOp.OpType.SET))),
                new AlterConfigsOptions().validateOnly(true));
        assertTrue(
                assertThrows(ExecutionException.class, () -> denied.all().get(10, TimeUnit.SECONDS))
                                .getCause()
                        instanceof TopicAuthorizationException);
    }

    private static List<AclBinding> workerAcls(Admin admin, String topic) throws Exception {
        final var filter = new AclBindingFilter(
                new ResourcePatternFilter(ResourceType.TOPIC, topic, PatternType.MATCH),
                new AccessControlEntryFilter(WORKER, null, AclOperation.ANY, AclPermissionType.ANY));
        return List.copyOf(admin.describeAcls(filter).values().get(10, TimeUnit.SECONDS));
    }

    private static Set<AclOperation> operations(List<AclBinding> acls, AclPermissionType type) {
        return acls.stream()
                .map(AclBinding::entry)
                .filter(entry -> type == entry.permissionType())
                .map(AccessControlEntry::operation)
                .collect(Collectors.toSet());
    }

    record Attached(OxiaSyncTargetKafkaReceiptProtectionCatalog catalog, TargetKafkaReceiptProtectionTrust trust) {}

    static Attached attached(
            OxiaSyncOwnerLeaseBackend.ClientHandle handle,
            String prefix,
            Path directory,
            TargetKafkaReceiptControlArtifact legacy,
            TargetKafkaReceiptControlArtifact next,
            KeyPair keys,
            TargetCatalogRootAuthority rootAuthority,
            KafkaClientArtifactTargetReceiptManagement manager)
            throws Exception {
        final var root = TargetKafkaReceiptManagementImage.decode(next.image());
        final var actor = TargetKafkaLegacyCatalogFixture.actor(next);
        final var material = List.of(legacy, next);
        assertTrue(sameActor(actor, TargetKafkaLegacyCatalogFixture.actor(legacy)));
        final var current = new AtomicReference<TargetReceiptCurrentManagement>();
        final Runnable session = () -> {
            handle.backend().assertConnectedSession();
            if (System.currentTimeMillis() >= next.control().registrationRetryUntil()) {
                throw new IllegalStateException("controlled current operator window expired");
            }
        };
        final var path = directory.resolve("mtls-current.properties");
        if (!Files.exists(path)) {
            final StringBuilder policy =
                    new StringBuilder("policy.version=1\npolicy.maximumInputBytes=32768\npolicy.entries=2\n");
            for (int i = 0; i < material.size(); i++) {
                final var original = material.get(i);
                final var image = TargetKafkaReceiptManagementImage.decode(original.image());
                final var body = Files.write(directory.resolve("mtls-management-" + i + ".image"), original.image());
                final var entry = Files.writeString(
                        directory.resolve("mtls-policy-" + i + ".properties"),
                        "roles=PLATFORM_OPERATOR,TENANT_POLICY_ADMINISTRATOR\nactorIdHash="
                                + Bytes.hex(actor.actorIdHash()) + "\ntenantResourceScopeHash="
                                + Bytes.hex(actor.tenantResourceScopeHash()) + "\nmanagementImageFile=" + body
                                + "\ntopicIdentityDigest=" + Bytes.hex(image.topicIdentity()) + "\nactions="
                                + (i == 0
                                        ? "BEGIN_INSTALLATION"
                                        : "OBSERVE,BEGIN_INSTALLATION,CREATE_ACLS,ALTER_CONFIGS,ACTIVATE_INSTALLATION,"
                                                + "BREAK_MANAGEMENT,PUBLISH_PROTECTION,PUBLISH_ANCHOR")
                                + "\n");
                policy.append("policy.")
                        .append(i)
                        .append(".inputFile=")
                        .append(entry)
                        .append('\n');
            }
            Files.writeString(path, policy);
        }
        current.set(TargetReceiptCurrentManagement.load(
                TargetReceiptCurrentManagement.prepare(path),
                () -> TargetKafkaLegacyCatalogFixture.snapshot(
                        actor, 1, current.get().policyDigest(), session),
                session));
        final var trust = new TargetKafkaReceiptProtectionTrust(
                TargetKafkaLegacyCatalogFixture.registrations(handle, prefix),
                (version, at) ->
                        version == 1 && material.stream().anyMatch(artifact -> at.equals(artifact.authorizedAt()))
                                ? keys.getPublic()
                                : null,
                (control, at) -> material.stream().anyMatch(artifact -> same(artifact, control, at)) ? actor : null,
                new TargetKafkaReceiptProtectionTrust.ReceiptScope() {
                    @Override
                    public void requireCovered(
                            TargetKafkaReceiptProtection protection,
                            PreparedControlOperation control,
                            ControlAuthorizationContext actual,
                            SourcePosition at) {
                        if (!same(next, control, at)
                                || !sameActor(actor, actual)
                                || !Arrays.equals(next.canonicalBytes(), protection.managementAuthorityImage())
                                || !Arrays.equals(root.controlScopeRef(), protection.controlScopeRef())
                                || !root.physicalTopic().equals(protection.physicalTopic())) {
                            throw new IllegalArgumentException("protection changes original authorized receipt scope");
                        }
                    }

                    @Override
                    public void requireManagementCovered(
                            TargetKafkaReceiptManagementImage image,
                            PreparedControlOperation control,
                            ControlAuthorizationContext actual,
                            SourcePosition at) {
                        if (!sameActor(actor, actual)
                                || material.stream()
                                        .noneMatch(artifact -> same(artifact, control, at)
                                                && Arrays.equals(image.canonicalBytes(), artifact.image()))) {
                            throw new IllegalArgumentException("management changes original authorized receipt scope");
                        }
                    }
                },
                manager::requireCurrent,
                current.get());
        final var catalog = new OxiaSyncTargetKafkaReceiptProtectionCatalog(
                handle, prefix, trust, TargetKafkaLegacyCatalogFixture.LIMITS, rootAuthority);
        manager.attach(catalog, trust);
        return new Attached(catalog, trust);
    }

    private static boolean same(
            TargetKafkaReceiptControlArtifact original, PreparedControlOperation control, SourcePosition at) {
        return at.equals(original.authorizedAt())
                && Arrays.equals(control.canonicalBytes(), original.control().canonicalBytes());
    }

    private static boolean sameActor(ControlAuthorizationContext expected, ControlAuthorizationContext actual) {
        return Arrays.equals(expected.actorIdHash(), actual.actorIdHash())
                && Arrays.equals(expected.roleSet().digest(), actual.roleSet().digest())
                && Arrays.equals(expected.tenantResourceScopeHash(), actual.tenantResourceScopeHash());
    }

    private static KafkaClientArtifactTargetReceiptAnchor.Protection protection(
            OxiaSyncTargetKafkaReceiptProtectionCatalog catalog,
            TargetKafkaReceiptControlArtifact original,
            byte[] expectedSdk) {
        return new KafkaClientArtifactTargetReceiptAnchor.Protection() {
            @Override
            public byte[] requireProtected(KafkaReceiptSlotResource resource, String topic, int partition) {
                final var active =
                        catalog.requireActive(resource, original.protection().evidenceGeneration(), original.digest());
                assertEquals(active.protection().physicalTopic(), topic);
                assertEquals(active.protection().physicalPartition(), partition);
                return active.digest();
            }

            @Override
            public void requireCurrent(
                    byte[] digest, KafkaReceiptSlotResource resource, String topic, int partition, byte[] sdk) {
                assertArrayEquals(requireProtected(resource, topic, partition), digest);
                assertArrayEquals(expectedSdk, sdk);
            }
        };
    }
}
