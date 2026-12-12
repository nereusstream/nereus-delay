package com.nereusstream.delay.ownership;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.protocol.ActivationBarrier;
import com.nereusstream.delay.protocol.AdapterKind;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.IngressCredentialBindingRef;
import com.nereusstream.delay.protocol.KafkaBrokerResourceIdentity;
import com.nereusstream.delay.protocol.KafkaIngressRouteResource;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.ProtocolCapabilityDeclaration;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.PublishAdmissionBody;
import com.nereusstream.delay.protocol.QuotaGrantRef;
import com.nereusstream.delay.protocol.RouteLifecycle;
import com.nereusstream.delay.protocol.RoutePartitionPolicy;
import com.nereusstream.delay.protocol.RouteSnapshot;
import com.nereusstream.delay.protocol.RoutingHashVersion;
import com.nereusstream.delay.protocol.TargetQuotaBookkeeping;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.route.OxiaRouteAuthoritySession;
import com.nereusstream.delay.route.OxiaSignedRouteSnapshotProvider;
import com.nereusstream.delay.route.OxiaSignedRouteSnapshotPublisher;
import com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture;
import com.nereusstream.delay.runtime.TargetSourceOperationEnvelope;
import com.nereusstream.delay.scheduler.BoundedAsyncMetricExporter;
import com.nereusstream.delay.scheduler.SchedulerBudget;
import com.nereusstream.delay.semantic.AuthenticatedTenantContext;
import com.nereusstream.delay.semantic.RouteSelectionHint;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.KeyCodec;
import com.nereusstream.delay.store.NativeResourceUsage;
import com.nereusstream.delay.store.RocksDbUsageLimits;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.WorkerLoadVector;
import com.nereusstream.delay.store.WorkerPlacementPolicy;
import com.nereusstream.delay.store.WorkerRuntimeResourceProbe;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

/** Actual pre-Host Source startup rejection, retaining the original Process/Store/lease cleanup graph. */
@Tag("real-service")
class OxiaRealFailedSourceStartupTest {
    private static final long MIB = 1L << 20;
    private static final long LEASE_MS = 60_000;

    @TempDir
    Path directory;

    @Test
    void sourcePlanCapacityRejectionClosesOriginalProcessAndCannotReleaseSuccessorLease() throws Exception {
        final String endpoint = System.getenv("NEREUS_DELAY_OXIA_ENDPOINT");
        Assumptions.assumeTrue(endpoint != null && !endpoint.isBlank(), "NEREUS_DELAY_OXIA_ENDPOINT missing");
        assertEquals("Linux", System.getProperty("os.name"), "this case requires the original Linux resource probe");
        final String namespace = System.getenv().getOrDefault("NEREUS_DELAY_OXIA_NAMESPACE", "default");
        final String prefix = "failed-source-startup/" + UUID.randomUUID();
        final Path root = Files.createDirectories(directory.resolve("process"));
        final var worker = OxiaRealManagedRegistryLifecycleTest.worker(root);
        final var connection = OxiaRealManagedRegistryLifecycleTest.connection(endpoint, namespace, prefix);
        final KeyPair routeKeys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final var registries = OxiaRealManagedRegistryLifecycleTest.registries(prefix, routeKeys);
        final var configuration = configuration(worker, connection);
        final var drain = new TargetOwnerDrainCoordinator.Request(
                System.currentTimeMillis() + 60_000, new SchedulerBudget(16, MIB, TimeUnit.SECONDS.toNanos(1)));
        System.out.println(
                "Actual failed Source Process resource observation: " + WorkerRuntimeResourceProbe.observe(root));
        TargetWorkerProcessRuntime process = null;
        try (var independent = OxiaSyncOwnerLeaseBackend.connect(
                        endpoint,
                        namespace,
                        "failed-source-independent-" + UUID.randomUUID(),
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(5),
                        connection.ownerPrefix());
                var routeSession = OxiaRouteAuthoritySession.connect(
                        endpoint,
                        namespace,
                        "failed-source-route-publisher-" + UUID.randomUUID(),
                        Duration.ofSeconds(15),
                        prefix + "/publisher")) {
            final var registrations =
                    new OxiaControlTargetRegistrationAuthority(new OxiaSyncControlTargetRegistrationBackend(
                            independent, registries.prefixes().registrations()));
            final var initial = TargetProtocolStoreTestFixture.initialSource(registrations);
            final var at = (KafkaSourcePosition) initial.entry().position();
            final var tenant = new AuthenticatedTenantContext(
                    hash("tenant"), initial.scope().tenantScope(), hash("actor"));
            // These signed Route/Source/clock/capacity inputs are explicit fixture metadata, not Broker/M proof.
            final var route = route(routeKeys, initial, tenant, System.currentTimeMillis());
            assertEquals(
                    1,
                    new OxiaSignedRouteSnapshotPublisher(
                                    routeSession, registries.prefixes().routes(), routeKeys.getPublic())
                            .publish(new RouteSelectionHint(AdapterKind.KAFKA, Bytes.utf8("failed-source")), route, 0)
                            .revision());
            final String workerId = "failed-source-worker";
            final var capabilities = new OxiaSyncProtocolCapabilityBackend(
                    independent, registries.prefixes().capabilities());
            final var declaration = capabilities.publish(
                    new ProtocolCapabilityDeclaration(
                            workerId, hash("worker"), List.of(route.protocolTuple()), 1, independent.sessionIdentity()),
                    0);
            final var assignments = new OxiaSyncWorkerAssignmentBackend(
                    independent, registries.prefixes().assignments());
            final var provider = new OxiaSignedRouteSnapshotProvider(
                    routeSession, registries.prefixes().routes(), routeKeys.getPublic(), System::currentTimeMillis);
            WorkerAssignmentAuthority.Publication publication = null;
            try {
                provider.refresh().toCompletableFuture().join();
                final var placement = new RouteWorkerAssignmentCoordinator(
                        provider,
                        new WorkerAssignmentCoordinator(
                                new WorkerPlacementPolicy(new WorkerPlacementPolicy.Configuration(1_000, 0, 0, 0, 0)),
                                assignments),
                        capabilities);
                publication = placement
                        .placeExact(tenant, at.shardId().routeIncarnation(), placement(workerId, at))
                        .publication();
                placement.requireAccepted(tenant, publication.revision(), publication.assignment());
                process = TargetWorkerProcessRuntime.open(
                        configuration,
                        registries,
                        null,
                        System::currentTimeMillis,
                        System::nanoTime,
                        event -> {},
                        () -> {});
                final var original = process;
                OxiaRealManagedRegistryLifecycleTest.await(original::advanceStartup, "failed Source Process startup");
                assertTrue(original.firstFailure().isEmpty());
                final var expected = publication;
                final var physicalCalls = new AtomicInteger();
                final var content = new TargetWorkerSourceRuntimeFactory.Content(
                        (entry, family, guard) -> {
                            throw new AssertionError(
                                    "Source provider must not run before Source plan capacity admission");
                        },
                        (metadata, scope, mutation) -> {
                            physicalCalls.incrementAndGet();
                            throw new AssertionError(
                                    "Root commit authority must not run before Source plan capacity admission");
                        },
                        (metadata, scope) -> {
                            throw new AssertionError("Source reads must not run before Source plan capacity admission");
                        },
                        Duration.ofSeconds(5),
                        MIB);
                final long requiredInputs = Math.addExact(
                        TargetSourceOperationEnvelope.basic().fixedRetainedBytes(), content.maximumBytes());
                final long availableInputs = Math.subtractExact(
                        worker.resources().certifiedJvmHeapBytes(), configuration.maximumMetricRetainedHeapBytes());
                assertTrue(
                        requiredInputs > availableInputs, "the original complete Source plan exceeds this actual heap");
                final var failure = assertThrows(
                        TargetWorkerSourceStartup.StartupFailure.class,
                        () -> original.initializeSource(
                                new TargetWorkerSourceStartup.Owner(
                                        tenant,
                                        expected,
                                        workerId,
                                        "failed-source-owner",
                                        LEASE_MS,
                                        System::currentTimeMillis),
                                initial,
                                content,
                                SourceReplaySuccessor.strictKafka()));
                final var rejection = assertInstanceOf(IllegalStateException.class, failure.getCause());
                assertEquals(
                        "complete Source plan/provider materials exceed the original Process input envelope",
                        rejection.getMessage());
                assertSame(failure, original.firstFailure().orElseThrow());
                assertEquals(0, physicalCalls.get());
                final var startup = failure.startup();
                assertSame(rejection, startup.firstFailure().orElseThrow());
                assertThrows(IllegalStateException.class, startup::activation);
                assertTrue(original.host().isEmpty());
                final var store = startup.store();
                final var resources = store.sharedResources();
                final var ledger = resources.nativeResourceLedger();
                final var held = ledger.snapshot();
                assertFalse(store.isClosed());
                assertFalse(resources.cleanupComplete());
                assertFalse(original.cleanupComplete());
                assertNull(store.appliedShardLogPosition());
                assertNull(store.get(
                        ColumnFamily.META,
                        TargetQuotaBookkeeping.keyFor(initial.scope().shard())));
                assertNull(store.get(ColumnFamily.META, KeyCodec.metaFixed(10)));
                assertTrue(store.scan(
                                ColumnFamily.META,
                                new byte[] {(byte) TargetKeyCodec.QUOTA_INCARNATION_TAG},
                                new byte[] {(byte) (TargetKeyCodec.QUOTA_INCARNATION_TAG + 1)},
                                1)
                        .isEmpty());
                assertTrue(held.activeAllocations() > 0);
                assertTrue(held.rocksDbUsage().rocksDbNativeBytes() > 0);
                assertNull(store.get(ColumnFamily.DEDUPE, firstKey(initial)));
                assertNull(store.get(ColumnFamily.DEDUPE, positionKey(initial)));
                final var observedLease =
                        independent.backend().current(initial.scope().shard()).orElseThrow();
                assertEquals(ShardLifecycleState.ACQUIRING, observedLease.state());
                assertEquals("failed-source-owner", observedLease.ownerId());
                assertArrayEquals(
                        expected.assignment().sourceAssignment().assignmentId(), observedLease.sourceAssignmentId());
                assertEquals(
                        expected.assignment().sourceAssignment().assignmentEpoch(),
                        observedLease.sourceAssignmentEpoch());
                final String markerPrefix = connection.ownerPrefix() + "/session/";
                final var markers = independent.client().list(markerPrefix, markerPrefix + '\uffff').stream()
                        .map(key -> independent.client().get(key))
                        .filter(marker -> marker.version()
                                .clientIdentifier()
                                .orElseThrow()
                                .equals(connection.clientIdentifier() + "-owner"))
                        .toList();
                assertEquals(1, markers.size());
                final var marker = markers.getFirst();
                assertArrayEquals(
                        HexFormat.of().parseHex(marker.key().substring(markerPrefix.length())), marker.value());
                assertArrayEquals(
                        observedLease.sessionIdentity(), OxiaSyncOwnerLeaseBackend.sessionIdentity(marker.version()));
                assertTrue(marker.version().sessionId().isPresent());
                assertEquals(
                        connection.clientIdentifier() + "-owner",
                        marker.version().clientIdentifier().orElseThrow());
                final var locked = assertThrows(RocksDBException.class, () -> openRawStore(store.dbPath(), initial));
                assertTrue(locked.getMessage().toLowerCase(Locale.ROOT).contains("lock"), locked::getMessage);
                assertTrue(
                        locked.getMessage()
                                .contains(store.dbPath().resolve("LOCK").toString()),
                        locked::getMessage);
                System.out.println("Original Source plan capacity rejected required=" + requiredInputs + ", available="
                        + availableInputs + ", real ACQUIRING lease=" + observedLease + ", actual Store="
                        + store.dbPath() + ", held ledger=" + held + ", native lock rejection="
                        + locked.getMessage());

                original.failControlledStartup(failure, drain);
                OxiaRealManagedRegistryLifecycleTest.await(
                        () -> original.stopFailedSourceAssembly(drain), "original failed Source/Process cleanup");
                assertTrue(store.isClosed());
                assertTrue(resources.cleanupComplete());
                assertTrue(original.cleanupComplete());
                assertTrue(startup.failedCleanupComplete());
                assertTrue(original.host().isEmpty());
                assertEquals(0, ledger.snapshot().activeAllocations());
                assertEquals(0, ledger.snapshot().otherNativeBytes());
                assertEquals(NativeResourceUsage.zero(), ledger.snapshot().rocksDbUsage());
                assertTrue(
                        independent.backend().current(initial.scope().shard()).isEmpty());
                assertNull(independent.client().get(marker.key()));
                openRawStore(store.dbPath(), initial);
                // Capacity was refused before SourcePlanInputs construction/accounting; no plan release is claimed.
                final var next = new OxiaOwnerLeaseStore(independent.backend())
                        .acquire(
                                expected.assignment().sourceAssignment(),
                                "successor-owner",
                                independent.sessionIdentity(),
                                System.currentTimeMillis(),
                                LEASE_MS)
                        .orElseThrow();
                try {
                    assertEquals(ShardLifecycleState.ACQUIRING, next.state());
                    assertTrue(Long.compareUnsigned(next.ownerEpoch(), observedLease.ownerEpoch()) > 0);
                    assertTrue(original.failControlledStartup(failure, drain));
                    assertTrue(original.stopFailedSourceAssembly(drain));
                    original.retryCleanup();
                    assertTrue(original.cleanupComplete());
                    assertTrue(next.sameIdentity(independent
                            .backend()
                            .current(initial.scope().shard())
                            .orElseThrow()));
                    assertEquals(0, ledger.snapshot().activeAllocations());
                    assertSame(failure, original.firstFailure().orElseThrow());
                    System.out.println("Failed Source cleanup completed with zero native allocations; successor epoch="
                            + next.ownerEpoch()
                            + " survives repeated original cleanup. No Host/Source consumer/M activation.");
                } finally {
                    assertTrue(independent.backend().release(next));
                }
            } catch (TargetWorkerProcessRuntime.StartupFailure failure) {
                process = failure.root();
                throw failure;
            } finally {
                if (process != null) {
                    final var original = process;
                    final var cause = original.firstFailure()
                            .orElseGet(() ->
                                    new IllegalStateException("test exited before the controlled Source failure"));
                    // initializeSource registers the original startup before it can throw at any earlier gate.
                    OxiaRealManagedRegistryLifecycleTest.await(
                            () -> original.failControlledStartup(cause, drain), "final original Process cleanup");
                }
                provider.close();
                if (publication != null) {
                    assertTrue(assignments.withdraw(publication));
                }
                assertTrue(capabilities.withdraw(declaration));
            }
        }
    }

    static TargetWorkerProcessRuntime.Configuration configuration(
            TargetWorkerRuntimeConfig worker, TargetWorkerOxiaRuntime.Connection connection) {
        return new TargetWorkerProcessRuntime.Configuration(
                worker,
                new TargetWorkerProcessRuntime.Limits(
                        2, 16, MIB, MIB, new BoundedAsyncMetricExporter.Limits(16, 16 << 10)),
                connection,
                new TargetWorkerProcessRuntime.ResourceMonitoring(
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new RocksDbUsageLimits(
                                MIB, 2 * MIB, 16, 32, MIB, 2 * MIB, 16, 32, MIB, 2 * MIB, 16, 32, 4 * MIB, 16 * MIB,
                                MIB, 2 * MIB, 16),
                        64 << 10));
    }

    static RouteWorkerAssignmentCoordinator.PlacementRequest placement(String workerId, KafkaSourcePosition at) {
        final long[] capacity = new long[CapacityDimension.COUNT];
        capacity[CapacityDimension.DB_INSTANCES.wireValue() - 1] = 1;
        final var available = new CapacityVector(capacity);
        return new RouteWorkerAssignmentCoordinator.PlacementRequest(
                at.shardId().partition(),
                hash("assignment"),
                1,
                hash("capacity"),
                1,
                List.of(new WorkerPlacementPolicy.WorkerCandidate(
                        workerId,
                        available,
                        CapacityVector.empty(),
                        0,
                        1,
                        0,
                        1,
                        WorkerLoadVector.empty(),
                        WorkerLoadVector.empty(),
                        System.currentTimeMillis(),
                        true,
                        0)),
                available,
                CapacityVector.empty(),
                CapacityVector.empty(),
                null,
                System.currentTimeMillis(),
                0,
                0);
    }

    static RouteSnapshot route(
            KeyPair keys, TargetWorkerSourceStartup.Initial initial, AuthenticatedTenantContext tenant, long now) {
        final var at = (KafkaSourcePosition) initial.entry().position();
        final var resource = BrokerResourceIdentity.kafka(
                new KafkaBrokerResourceIdentity(at.authenticatedClusterId(), at.nativeTopicUuid()));
        final var quota = new QuotaGrantRef(
                hash("route-quota"),
                1,
                new PublishAdmissionBody.ChargeVector(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0));
        final var partitions = new ArrayList<RoutePartitionPolicy>();
        for (int partition = 0; partition <= at.shardId().partition(); partition++) {
            partitions.add(new RoutePartitionPolicy(
                    partition,
                    ActivationBarrier.kafka(resource, partition, 0, 0),
                    quota,
                    1,
                    hash("route-guard-" + partition)));
        }
        return RouteSnapshot.create(
                at.shardId().routeIncarnation(),
                tenant.authenticatedTenantScopeHash(),
                tenant.tenantRoutingScope(),
                RouteLifecycle.ACTIVE_FOR_NEW,
                now + 120_000,
                new KafkaIngressRouteResource(
                        at.authenticatedClusterId(),
                        "failed-source-metadata-fixture",
                        at.nativeTopicUuid(),
                        partitions.size()),
                RoutingHashVersion.ROUTING_HASH,
                ProtocolTuple.currentSystemMutation(),
                1,
                partitions,
                100,
                200,
                1024,
                4096,
                10,
                8192,
                500,
                now,
                now + 120_000,
                new IngressCredentialBindingRef(
                        hash("binding"), 1, hash("binding-digest"), hash("credential"), hash("scope")),
                hash("route-prerequisite"),
                new TrustedUtcIntervalEvidence(
                        now,
                        now + 1,
                        TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                        Bytes.utf8("fixture-clock"),
                        1,
                        1,
                        System.nanoTime(),
                        hash("clock-evidence"),
                        0,
                        null),
                1,
                keys.getPrivate());
    }

    private static byte[] hash(String value) {
        return Bytes.sha256(Bytes.utf8("failed-source-startup-fixture/" + value));
    }

    private static byte[] firstKey(TargetWorkerSourceStartup.Initial initial) {
        return Bytes.concat(
                new byte[] {(byte) TargetKeyCodec.RESULT_SYSTEM_TAG, TargetKeyCodec.KEY_FORMAT},
                initial.entry().mutation().systemMutationId());
    }

    private static byte[] positionKey(TargetWorkerSourceStartup.Initial initial) {
        return Bytes.concat(
                new byte[] {(byte) TargetKeyCodec.RESULT_POSITION_TAG, TargetKeyCodec.KEY_FORMAT},
                initial.entry().position().canonicalBytes());
    }

    /** Same native open before/after cleanup; no Target format gate or business activation substitutes for the lock. */
    private static void openRawStore(Path path, TargetWorkerSourceStartup.Initial initial) throws RocksDBException {
        final List<byte[]> names;
        try (var listing = new Options()) {
            names = RocksDB.listColumnFamilies(listing, path.toString());
        }
        final var options =
                names.stream().map(ignored -> new ColumnFamilyOptions()).toList();
        final var descriptors = new ArrayList<ColumnFamilyDescriptor>();
        final var handles = new ArrayList<ColumnFamilyHandle>();
        for (int index = 0; index < names.size(); index++) {
            descriptors.add(new ColumnFamilyDescriptor(names.get(index), options.get(index)));
        }
        try (var dbOptions = new DBOptions().setCreateIfMissing(false).setCreateMissingColumnFamilies(false)) {
            RocksDB db = null;
            try {
                db = RocksDB.open(dbOptions, path.toString(), descriptors, handles);
                assertEquals(names.size(), handles.size());
                final int metadata = names.stream()
                        .map(name -> new String(name, StandardCharsets.UTF_8))
                        .toList()
                        .indexOf(ColumnFamily.META.rocksName());
                assertTrue(metadata >= 0);
                assertNull(db.get(
                        handles.get(metadata),
                        TargetQuotaBookkeeping.keyFor(initial.scope().shard())));
                assertNull(db.get(handles.get(metadata), KeyCodec.metaFixed(10)));
                try (var roots = db.newIterator(handles.get(metadata))) {
                    roots.seek(new byte[] {(byte) TargetKeyCodec.QUOTA_INCARNATION_TAG});
                    assertFalse(roots.isValid()
                            && Byte.toUnsignedInt(roots.key()[0]) == TargetKeyCodec.QUOTA_INCARNATION_TAG);
                    roots.status();
                }
                final int dedupe = names.stream()
                        .map(name -> new String(name, StandardCharsets.UTF_8))
                        .toList()
                        .indexOf(ColumnFamily.DEDUPE.rocksName());
                assertTrue(dedupe >= 0);
                assertNull(db.get(handles.get(dedupe), firstKey(initial)));
                assertNull(db.get(handles.get(dedupe), positionKey(initial)));
            } finally {
                handles.forEach(ColumnFamilyHandle::close);
                if (db != null) {
                    db.close();
                }
            }
        } finally {
            options.forEach(ColumnFamilyOptions::close);
        }
    }
}
