package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.guard;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import com.nereusstream.delay.ownership.InMemoryOwnerLeaseStore;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.ShardLifecycleState;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CheckpointUploadIntent;
import com.nereusstream.delay.protocol.CheckpointUploadState;
import com.nereusstream.delay.protocol.KafkaActivationBarrier;
import com.nereusstream.delay.protocol.ObjectStoreProfileSemantic;
import com.nereusstream.delay.protocol.ObjectStoreProviderKind;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.ProfileKind;
import com.nereusstream.delay.protocol.ProfileRef;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.scheduler.SchedulerBudget;
import com.nereusstream.delay.scheduler.WorkClass;
import com.nereusstream.delay.scheduler.WorkClassExecutionRegistry;
import com.nereusstream.delay.scheduler.WorkClassPolicy;
import com.nereusstream.delay.scheduler.WorkClassRuntimeConfig;
import com.nereusstream.delay.store.CheckpointFileInventory;
import com.nereusstream.delay.store.CheckpointManifest;
import com.nereusstream.delay.store.CheckpointManifestLimits;
import com.nereusstream.delay.store.CheckpointUploadIntentStore;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.KeyCodec;
import com.nereusstream.delay.store.S3CompatibleCheckpointObjectStoreAdapter;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.SharedRocksDbResources;
import com.nereusstream.delay.store.TargetCheckpointCandidateTestBridge;
import com.nereusstream.delay.store.TargetCheckpointCandidateWorkClassExecutor;
import com.nereusstream.delay.store.TargetCheckpointControlAuthority;
import com.nereusstream.delay.store.TargetCheckpointDependencies;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot;
import com.nereusstream.delay.store.TargetCheckpointSemanticSnapshotTestBridge;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Storage-only prestate from a signed Root; its source, capacity and management grants are test inputs. */
class TargetRootCheckpointIntegrationTest {
    static final CheckpointManifestLimits PHYSICAL =
            new CheckpointManifestLimits(128, 64L << 20, 16L << 20, 4096, 1 << 20, 128, 4096);
    static final TargetCheckpointRootVerifier.QuotaAuditLimits QUOTA =
            new TargetCheckpointRootVerifier.QuotaAuditLimits(8192, 32L << 20);
    static final TargetCheckpointRootVerifier.LedgerAuditLimits LEDGER =
            new TargetCheckpointRootVerifier.LedgerAuditLimits(8192, 32L << 20, 8192, 32L << 20);
    static final TargetCheckpointSemanticSnapshot.Limits SEMANTIC =
            new TargetCheckpointSemanticSnapshot.Limits(128, 4 << 20, 4 << 20);

    @TempDir
    Path directory;

    @Test
    void signedRootProducesAuthenticatedFormat2Candidate() throws Exception {
        exerciseSignedRoot(false);
    }

    @Test
    @Tag("real-service")
    void signedRootPublishesAndRestoresThroughRealOxiaAndMinio() throws Exception {
        required("NEREUS_DELAY_OXIA_ENDPOINT");
        required("NEREUS_DELAY_MINIO_ENDPOINT");
        required("NEREUS_DELAY_MINIO_BUCKET");
        required("NEREUS_DELAY_MINIO_ACCESS_KEY");
        required("NEREUS_DELAY_MINIO_SECRET_KEY");
        exerciseSignedRoot(true);
    }

    private void exerciseSignedRoot(boolean realObjectStore) throws Exception {
        final var fixture = new TargetProtocolStoreTestFixture();
        final var config = ShardStoreConfig.defaults(directory.resolve("source"));
        try (var resources = new SharedRocksDbResources(config);
                var store = ShardStore.createTarget(config, fixture.scope.shard(), resources)) {
            final var initial = fixture.bootstrap(store, new TargetStoreBackend.WriteLimits(64, 2 << 20));
            final var leases = new OxiaOwnerLeaseStore(new InMemoryOwnerLeaseStore());
            final var assignment = new SourceAssignment(
                    fixture.scope.shard(),
                    bytes(32, 20),
                    1,
                    new KafkaActivationBarrier(
                            fixture.scope.shard(),
                            fixture.earlier.authenticatedClusterId(),
                            fixture.earlier.nativeTopicUuid(),
                            fixture.earlier.offset()));
            final var acquiring = leases.acquire(assignment, "root-image", bytes(32, 21), 1, 10_000)
                    .orElseThrow();
            final var owner = leases.transition(acquiring, ShardLifecycleState.ACTIVE_FOR_COMMANDS)
                    .orElseThrow();
            store.recordOpenedOwnerEpoch(owner.ownerEpoch());
            final var reopened = TargetStoreBootstrap.reopenForArchiveRecovery(
                    store,
                    fixture.scope,
                    new TargetStoreBackend.WriteLimits(64, 2 << 20),
                    budget(),
                    (view, read) -> guard(),
                    LEDGER);
            final var dependencies = reopened.dependencies();
            final var controls = new TargetCheckpointControlAuthority(
                    fixture.registrations,
                    (version, at) -> version == 1 ? fixture.keys.getPublic() : null,
                    (input, first) -> assertArrayEquals(
                            input.source().canonicalBytes(),
                            first.mutation().source().canonicalBytes()),
                    (registered, input) -> new TargetCheckpointControlAuthority.Authorization(
                            fixture.actor,
                            expected -> java.util.Arrays.equals(
                                    expected.canonicalBytes(),
                                    fixture.rootOperation.control().canonicalBytes())),
                    budget(),
                    () -> assertFalse(store.isClosed()));
            final var snapshot = TargetCheckpointSemanticSnapshot.collect(
                            dependencies,
                            List.of(),
                            TargetCheckpointSemanticSnapshotTestBridge.emptyProfiles(),
                            (ref, at) -> {
                                throw new AssertionError("Root has no retry-policy dependency");
                            },
                            ref -> {
                                throw new AssertionError("Root has no trust-set dependency");
                            },
                            budget(),
                            SEMANTIC,
                            () -> assertFalse(store.isClosed()))
                    .withControlInputs(
                            dependencies,
                            List.of(new TargetCheckpointDependencies.ControlImage(
                                    fixture.earlier, fixture.rootOperation.mutation())),
                            budget(),
                            SEMANTIC,
                            controls,
                            () -> assertFalse(store.isClosed()));
            final var profile = realObjectStore ? minioProfile() : null;
            final var pending = new CheckpointUploadIntent(
                    new ShardSubject(fixture.scope.shard()),
                    fixture.lineage,
                    bytes(16, 22),
                    new OwnerIdentity(bytes(16, 23), bytes(16, 24), owner.ownerEpoch(), owner.leaseToken()),
                    store.metadata().storeIncarnation(),
                    bytes(32, 25),
                    1,
                    null,
                    null,
                    profile == null
                            ? new ProfileRef(bytes(8, 26), 1, bytes(32, 27), ProfileKind.OBJECT_STORE)
                            : profile.ref(),
                    new TrustedUtcIntervalEvidence(
                            900,
                            1000,
                            TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                            bytes(8, 28),
                            1,
                            1,
                            1,
                            bytes(32, 29),
                            0,
                            null),
                    9000,
                    CheckpointUploadState.PENDING_UPLOAD,
                    1,
                    null,
                    null);
            final var intents = new CheckpointUploadIntentStore();
            intents.create(pending);
            final var registry = workClasses();
            final var candidates =
                    new TargetCheckpointCandidateWorkClassExecutor(registry, store, leases, intents, () -> 1000);
            final var attempt =
                    candidates.submitSemantic(new TargetCheckpointCandidateWorkClassExecutor.SemanticRequest(
                            new TargetCheckpointCandidateWorkClassExecutor.Request(
                                    directory.resolve("candidate"), pending, owner, PHYSICAL, QUOTA, LEDGER),
                            snapshot,
                            SEMANTIC,
                            () -> assertFalse(store.isClosed())));
            registry.runTurn(new SchedulerBudget(1, attempt.task().bytes(), 60_000_000_000L));
            final var outcome = attempt.outcome().orElseThrow();
            if (outcome.failure() != null) {
                throw new AssertionError("signed Root candidate creation failed", outcome.failure());
            }
            final var exact = new TargetCheckpointSemanticSnapshot.Limits(
                    SEMANTIC.maximumRecords(), snapshot.canonicalBytes().length, SEMANTIC.maximumAdmissionFrameBytes());
            final var explicit = TargetCheckpointRootVerifier.auditImageSemanticSnapshot(
                    outcome.checkpointPath(), fixture.scope.shard(), PHYSICAL, QUOTA, LEDGER, snapshot, exact);
            final var persisted = TargetCheckpointRootVerifier.auditPersistedSemanticSnapshot(
                    outcome.checkpointPath(), fixture.scope.shard(), PHYSICAL, QUOTA, LEDGER, exact);
            assertEquals(fixture.earlier, explicit.root().source());
            assertEquals(explicit.root().source(), persisted.root().source());
            assertEquals(explicit.root().mutationSequence(), persisted.root().mutationSequence());
            assertArrayEquals(
                    explicit.dependencies().storedControlsDigest(),
                    persisted.dependencies().storedControlsDigest());
            final var shortLimit = new TargetCheckpointSemanticSnapshot.Limits(
                    exact.maximumRecords(), exact.maximumBytes() - 1, exact.maximumAdmissionFrameBytes());
            final var shortage = assertThrows(
                    IllegalArgumentException.class,
                    () -> TargetCheckpointRootVerifier.auditImageSemanticSnapshot(
                            outcome.checkpointPath(),
                            fixture.scope.shard(),
                            PHYSICAL,
                            QUOTA,
                            LEDGER,
                            snapshot,
                            shortLimit));
            assertEquals("Target semantic snapshot exceeds its byte bound", shortage.getMessage());
            final var files = CheckpointFileInventory.collect(outcome.checkpointPath(), PHYSICAL).stream()
                    .map(file -> new CheckpointManifest.FileEntry(
                            file.name(), file.length(), file.checksum(), file.checksum(), file.checksum(), null))
                    .toList();
            final var image =
                    TargetCheckpointRootVerifier.authenticateCandidate(new TargetCheckpointRootVerifier.CandidateImage(
                            outcome.checkpointPath(),
                            pending,
                            0,
                            files,
                            PHYSICAL,
                            QUOTA,
                            LEDGER,
                            SEMANTIC,
                            (manifest, proof, companion) -> {
                                assertArrayEquals(
                                        initial.root().canonicalBytes(),
                                        proof.root().root().canonicalBytes());
                                assertEquals(fixture.earlier, proof.root().source());
                                assertEquals(
                                        1, proof.dependencies().controlResults().size());
                                controls.authenticateSnapshot(
                                        proof.dependencies(),
                                        companion,
                                        SEMANTIC,
                                        (input, registered, mutation, at) -> {
                                            assertArrayEquals(
                                                    fixture.snapshot().canonicalBytes(), input.canonicalBytes());
                                            assertArrayEquals(
                                                    fixture.rootOperation
                                                            .control()
                                                            .canonicalBytes(),
                                                    registered.canonicalBytes());
                                            assertArrayEquals(
                                                    fixture.rootOperation
                                                            .mutation()
                                                            .canonicalEnvelope(),
                                                    mutation.canonicalEnvelope());
                                            assertEquals(fixture.earlier, at);
                                            return fixture.snapshotKeys.getPublic();
                                        });
                            },
                            () -> assertFalse(store.isClosed())));
            assertEquals(2, image.manifest().storeFormatVersion());
            assertArrayEquals(fixture.lineage, image.manifest().recoveryLineageId());
            assertEquals(fixture.earlier, image.manifest().appliedShardLogPosition());
            assertNotNull(image.restoreAuthentication(budget()));
            publishAndRestore(fixture, initial, store, resources, registry, image, profile);
        }
    }

    private void publishAndRestore(
            TargetProtocolStoreTestFixture fixture,
            TargetStoreBootstrap.Initialized initial,
            ShardStore original,
            SharedRocksDbResources resources,
            WorkClassExecutionRegistry registry,
            TargetCheckpointRootVerifier.AuthenticatedImage image,
            ProfileSemanticEnvelope profile) {
        final byte[] controlKey = KeyCodec.metaFixed(10);
        final byte[] resultKey = Bytes.concat(
                new byte[] {TargetKeyCodec.RESULT_SYSTEM_TAG, TargetKeyCodec.KEY_FORMAT},
                fixture.rootOperation.mutation().systemMutationId());
        final byte[] control = original.get(ColumnFamily.META, controlKey);
        final byte[] first = original.get(ColumnFamily.DEDUPE, resultKey);
        assertNotNull(control);
        assertNotNull(first);
        final java.util.function.BiConsumer<ShardStore, TargetCheckpointCandidateTestBridge.PublishedRecovery> verify =
                (installed, recovery) -> {
                    final var restored = TargetStoreBootstrap.reopen(
                            installed,
                            fixture.scope,
                            new TargetStoreBackend.WriteLimits(64, 2 << 20),
                            budget(),
                            (view, read) -> guard());
                    assertArrayEquals(
                            initial.root().canonicalBytes(), restored.root().canonicalBytes());
                    assertArrayEquals(fixture.lineage, restored.root().recoveryLineage());
                    assertEquals(fixture.earlier, installed.appliedShardLogPosition());
                    assertEquals(original.shardMutationSequence(), installed.shardMutationSequence());
                    assertArrayEquals(control, installed.get(ColumnFamily.META, controlKey));
                    assertArrayEquals(first, installed.get(ColumnFamily.DEDUPE, resultKey));
                    assertEquals(2, installed.metadata().storeFormatVersion());
                    assertArrayEquals(
                            original.metadata().dbIdentity(),
                            installed.metadata().dbIdentity());
                    org.junit.jupiter.api.Assertions.assertNotEquals(
                            original.metadata().storeIncarnationUuid(),
                            installed.metadata().storeIncarnationUuid());
                    assertEquals(
                            com.nereusstream.delay.protocol.RecoveryInstallPhase.INSTALLED,
                            installed.recoveryMetadata().installState().phase());
                };
        if (profile == null) {
            TargetCheckpointCandidateTestBridge.publishTargetFixture(
                    resources, registry, image, PHYSICAL, directory.resolve("published-objects"), verify);
            return;
        }
        try (var http =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
            final var adapter = new S3CompatibleCheckpointObjectStoreAdapter(
                    profile,
                    URI.create(required("NEREUS_DELAY_MINIO_ENDPOINT")),
                    region(),
                    required("NEREUS_DELAY_MINIO_BUCKET"),
                    required("NEREUS_DELAY_MINIO_ACCESS_KEY"),
                    required("NEREUS_DELAY_MINIO_SECRET_KEY"),
                    null,
                    PHYSICAL,
                    http,
                    Clock.systemUTC(),
                    Duration.ofSeconds(30));
            TargetCheckpointCandidateTestBridge.publishTargetFixture(
                    resources,
                    registry,
                    image,
                    PHYSICAL,
                    directory.resolve("published-objects"),
                    verify,
                    profile.ref(),
                    adapter,
                    adapter);
            adapter.beginProviderQuiescence();
            assertEquals(0, adapter.requireProviderQuiescence().activeOperationCount());
        }
    }

    static ProfileSemanticEnvelope minioProfile() {
        final URI endpoint = URI.create(required("NEREUS_DELAY_MINIO_ENDPOINT"));
        final String bucket = required("NEREUS_DELAY_MINIO_BUCKET");
        final String access = required("NEREUS_DELAY_MINIO_ACCESS_KEY");
        return new ProfileSemanticEnvelope(
                ProfileKind.OBJECT_STORE,
                Bytes.utf8("root-checkpoint-minio"),
                1,
                new ObjectStoreProfileSemantic(
                        ObjectStoreProviderKind.S3_COMPATIBLE,
                        S3CompatibleCheckpointObjectStoreAdapter.endpointConfigDigest(endpoint, region(), bucket),
                        S3CompatibleCheckpointObjectStoreAdapter.credentialAuthorizationScopeDigest(
                                access, region(), bucket),
                        1,
                        true,
                        true,
                        true,
                        true,
                        bytes(32, 30),
                        1 << 20,
                        ObjectStoreProfileSemantic.SINGLE_PUT,
                        1,
                        bytes(32, 31)));
    }

    static String region() {
        final String configured = System.getenv("NEREUS_DELAY_MINIO_REGION");
        return configured == null || configured.isBlank() ? "us-east-1" : configured;
    }

    static String required(String name) {
        final String value = System.getenv(name);
        Assumptions.assumeTrue(value != null && !value.isBlank(), name + " is required");
        return value;
    }

    static WorkClassExecutionRegistry workClasses() {
        final var policies = new EnumMap<WorkClass, WorkClassPolicy>(WorkClass.class);
        for (var work : WorkClass.values()) {
            final boolean protectedClass = work != WorkClass.QUERY && work != WorkClass.CHECKPOINT;
            policies.put(
                    work,
                    new WorkClassPolicy(
                            1,
                            2,
                            64L << 20,
                            1,
                            64L << 20,
                            60_000_000_000L,
                            protectedClass ? 1 : 0,
                            protectedClass ? 1 : 0,
                            work == WorkClass.LEASE_FENCE));
        }
        return new WorkClassExecutionRegistry(
                new WorkClassRuntimeConfig(policies, 128, 64L << 20, 16, 128L << 20), () -> 0);
    }
}
