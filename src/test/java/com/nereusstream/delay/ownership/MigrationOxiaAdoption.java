package com.nereusstream.delay.ownership;

import static com.nereusstream.delay.store.TargetCheckpointCandidateTestBridge.acquireRestoreLease;
import static com.nereusstream.delay.store.TargetCheckpointCandidateTestBridge.installTarget;
import static com.nereusstream.delay.store.TargetCheckpointCandidateTestBridge.readerInitializationFixture;
import static com.nereusstream.delay.store.TargetCheckpointCandidateTestBridge.restorationWorkClasses;
import static com.nereusstream.delay.store.TargetCheckpointCandidateTestBridge.withManagedClient;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CheckpointUploadIntent;
import com.nereusstream.delay.protocol.CheckpointUploadState;
import com.nereusstream.delay.protocol.KafkaActivationBarrier;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.RecoveryCandidateKind;
import com.nereusstream.delay.protocol.RecoveryCandidateRef;
import com.nereusstream.delay.protocol.RecoveryInstallPhase;
import com.nereusstream.delay.protocol.RecoveryInstallState;
import com.nereusstream.delay.protocol.RecoveryPin;
import com.nereusstream.delay.protocol.TargetMigrationPlan;
import com.nereusstream.delay.runtime.TargetMigrationStore;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.CheckpointManifest;
import com.nereusstream.delay.store.CheckpointManifestLimits;
import com.nereusstream.delay.store.CheckpointPublicationCoordinator;
import com.nereusstream.delay.store.CheckpointRestoreCoordinator;
import com.nereusstream.delay.store.FilesystemCheckpointDownloadAdapter;
import com.nereusstream.delay.store.FilesystemCheckpointUploadAdapter;
import com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.SharedRocksDbResources;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier.AuthenticatedImage;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;

/** A real Catalog/assignment handoff with a controlled placement, reader set and filesystem object store. */
public final class MigrationOxiaAdoption {
    private MigrationOxiaAdoption() {}

    private record InterruptedAfterCatalog(byte[] session, CheckpointUploadIntent published, byte[] receipt) {}

    public static void verify(
            SharedRocksDbResources resources,
            TargetMigrationStore.Activated applied,
            CheckpointUploadIntent pending,
            AuthenticatedImage image,
            CheckpointManifestLimits limits,
            Path objectRoot,
            BiFunction<Path, CheckpointManifest, AuthenticatedImage> authenticate,
            String prefix)
            throws Exception {
        final var root = applied.migration();
        final var store = applied.candidate().store();
        final var shard = root.plan().scope().shard();
        final var placement = placement(root.plan());
        final long before = store.latestSequenceNumber();
        assertEquals(root.activatedAt().source(), image.manifest().appliedShardLogPosition());
        assertEquals(root.activatedAt().sequence(), image.manifest().shardMutationSequence());
        final var gap = withManagedClient(resources, image::requireCurrent, session -> {
            final var assignments = new OxiaSyncWorkerAssignmentBackend(session, prefix);
            final var previous = assignments.publish(placement, 0);
            assertEquals(1, previous.revision());
            final var catalog = new OxiaSyncCheckpointPublicationBackend(session, prefix, limits);
            catalog.requireOriginalEvidenceOwner(session.backend());
            assertEquals(pending, catalog.create(pending, image::requireCurrent));
            final var publication = new CheckpointPublicationCoordinator(resources, catalog, limits, catalog)
                    .publishMigration(
                            pending,
                            image,
                            pending.checkpointCreatedAt().latestEpochMs(),
                            new FilesystemCheckpointUploadAdapter(objectRoot, "fixture", limits),
                            readerInitializationFixture(catalog, pending, image, session, prefix, false),
                            applied);
            assertEquals(
                    CheckpointUploadState.PUBLISHED, publication.uploadIntent().state());
            assertEquals(2, publication.catalogPublication().catalogGeneration());
            final var receipt = TargetMigrationAssignmentReceipt.from(
                    previous, applied, image.manifest(), catalog.migrationNamespace());
            catalog.adoptMigration(applied, image, receipt, image::requireCurrent);
            assertTrue(previous.sameIdentity(assignments.current(shard).orElseThrow()));
            return new InterruptedAfterCatalog(
                    session.sessionIdentity(), publication.uploadIntent(), receipt.canonicalBytes());
        });

        // The first SDK has terminated. Rebuild the receipt only from the live Store and the new SDK's reads.
        final var adopted = withManagedClient(resources, applied::requireCurrent, session -> {
            assertFalse(Arrays.equals(gap.session(), session.sessionIdentity()));
            final var assignments = new OxiaSyncWorkerAssignmentBackend(session, prefix);
            final var previous = assignments.current(shard).orElseThrow();
            assertEquals(1, previous.revision());
            assertEquals(placement, previous.assignment());
            assertNull(previous.migration());
            assertThrows(IllegalStateException.class, () -> previous.requireMigration(store.metadata(), root));
            final var catalog = new OxiaSyncCheckpointPublicationBackend(session, prefix, limits);
            catalog.requireOriginalEvidenceOwner(session.backend());
            final var original = catalog.currentInitialization().orElseThrow().pending();
            assertEquals(pending, original);
            assertEquals(gap.published(), catalog.currentPublishedFor(original).orElseThrow());
            final var manifest = catalog.manifest(original.checkpointId()).orElseThrow();
            final var receipt =
                    TargetMigrationAssignmentReceipt.from(previous, applied, manifest, catalog.migrationNamespace());
            assertArrayEquals(gap.receipt(), receipt.canonicalBytes());
            catalog.requireMigration(receipt, manifest);
            final var download = catalog.publishedDownload(new RecoveryCandidateRef(
                    RecoveryCandidateKind.CATALOG_CHECKPOINT,
                    original.recoveryLineageId(),
                    original.checkpointId(),
                    manifest.manifestSha256(),
                    null));
            final var copy = new FilesystemCheckpointDownloadAdapter(objectRoot, limits)
                    .download(download, objectRoot.resolveSibling(objectRoot.getFileName() + "-download"));
            final var recovered = authenticate.apply(copy, manifest);
            assertEquals(copy.toAbsolutePath().normalize(), recovered.image());
            final var retry = new CheckpointPublicationCoordinator(resources, catalog, limits, catalog)
                    .publishMigration(
                            original,
                            recovered,
                            original.checkpointCreatedAt().latestEpochMs(),
                            request -> {
                                throw new AssertionError("published migration must not upload twice");
                            },
                            readerInitializationFixture(catalog, original, recovered, session, prefix, false),
                            applied);
            assertEquals(gap.published(), retry.uploadIntent());
            assertEquals(2, retry.catalogPublication().catalogGeneration());
            catalog.adoptMigration(applied, recovered, receipt, recovered::requireCurrent);
            final var next = assignments.adoptMigration(
                    previous, applied, recovered, catalog, receipt, recovered::requireCurrent);
            assertTrue(next.sameIdentity(assignments.adoptMigration(
                    previous, applied, recovered, catalog, receipt, recovered::requireCurrent)));
            final var current = assignments.current(shard).orElseThrow();
            assertTrue(next.sameIdentity(current));
            assertEquals(2, catalog.checkpointHead().catalogGeneration());
            catalog.requireMigration(current.migration(), manifest);
            return current;
        });
        assertEquals(2, adopted.revision());
        assertEquals(placement, adopted.assignment());
        assertArrayEquals(gap.receipt(), adopted.migration().canonicalBytes());
        adopted.requireMigration(store.metadata(), root);
        applied.requireCurrent();
        assertEquals(root.activatedAt().source(), store.appliedShardLogPosition());
        assertEquals(root.activatedAt().sequence(), store.shardMutationSequence());
        assertEquals(before, store.latestSequenceNumber());
    }

    /** A new SDK and physical Store after both publishers and the Store that committed A have closed. */
    public static void restore(
            SharedRocksDbResources resources,
            String prefix,
            TargetMigrationPlan plan,
            CheckpointManifestLimits limits,
            Path objectRoot,
            CheckpointUploadIntent pending,
            BiFunction<Path, CheckpointManifest, AuthenticatedImage> authenticate,
            BiConsumer<ShardStore, WorkerAssignmentAuthority.Publication> inspect)
            throws Exception {
        withManagedClient(resources, prefix, resources::requireRuntimeBusinessAdmission, session -> {
            final var shard = plan.scope().shard();
            final var assignments = new OxiaSyncWorkerAssignmentBackend(session, prefix);
            final var current = assignments.current(shard).orElseThrow();
            final var receipt = current.migration();
            assertEquals(2, current.revision());
            assertEquals(placement(plan), current.assignment());
            assertEquals(plan, receipt.plan());
            final var catalog = new OxiaSyncCheckpointPublicationBackend(session, prefix, limits);
            catalog.requireOriginalEvidenceOwner(session.backend());
            final var anchor = catalog.manifest(receipt.checkpointId()).orElseThrow();
            catalog.requireMigration(receipt, anchor);
            assertEquals(receipt.activation().source(), anchor.appliedShardLogPosition());
            assertEquals(receipt.activation().sequence(), anchor.shardMutationSequence());
            final var manifest = catalog.manifest(pending.checkpointId()).orElseThrow();
            final boolean child = pending.parentCheckpointId() != null;
            assertEquals(child ? 1 : 0, manifest.lineageGeneration());
            if (child) {
                assertArrayEquals(
                        anchor.checkpointId(), manifest.parentCheckpoint().checkpointId());
                assertEquals(
                        Bytes.hex(anchor.manifestSha256()),
                        manifest.parentCheckpoint().manifestSha256());
            }
            final var candidate = new RecoveryCandidateRef(
                    RecoveryCandidateKind.CATALOG_CHECKPOINT,
                    plan.newLineage(),
                    manifest.checkpointId(),
                    manifest.manifestSha256(),
                    null);
            final var target = objectRoot.resolveSibling("restore-" + Bytes.hex(manifest.checkpointId()));
            final var download = catalog.publishedDownload(candidate);
            assertEquals(catalog.currentPublishedFor(pending).orElseThrow().publishedManifest(), download.resource());
            final var downloader = new FilesystemCheckpointDownloadAdapter(objectRoot, limits);
            final var copy = downloader.download(download, target.resolve("audit"));
            final var image = authenticate.apply(copy, manifest);
            assertEquals(copy.toAbsolutePath().normalize(), image.image());
            assertArrayEquals(manifest.canonicalJsonBytes(), image.manifest().canonicalJsonBytes());

            final var leases = new OxiaOwnerLeaseStore(session.backend());
            final var recoverySession = session.sessionIdentity();
            final var lease = acquireRestoreLease(
                    leases,
                    current.assignment().sourceAssignment(),
                    recoverySession,
                    manifest.createdBy().ownerEpoch());
            try {
                assertTrue(catalog.activeRecoveryPin().isEmpty());
                final var floor =
                        catalog.advanceFloor(manifest.checkpointId(), child ? 4 : 3, manifest.evidenceCursors());
                assertEquals(child ? 5 : 4, floor.catalogGeneration());
                if (child) {
                    assertThrows(IllegalStateException.class, () -> catalog.validatePublishedRestoreCandidate(anchor));
                    assertThrows(IllegalStateException.class, () -> catalog.requireMigration(receipt, anchor));
                }
                final var id = UUID.randomUUID();
                final var pin = new RecoveryPin(
                        Bytes.concat(
                                Bytes.u64beBits(id.getMostSignificantBits()),
                                Bytes.u64beBits(id.getLeastSignificantBits())),
                        pending.shard(),
                        new OwnerIdentity(
                                pending.owner().deploymentId(),
                                pending.owner().workerRunId(),
                                lease.ownerEpoch(),
                                lease.leaseToken()),
                        candidate,
                        floor,
                        floor.catalogGeneration(),
                        recoverySession);
                final java.util.function.Consumer<RecoveryPin> held = expectedPin -> {
                    image.requireCurrent();
                    final var active = leases.current(shard).orElseThrow();
                    assertTrue(lease.sameIdentity(active));
                    assertTrue(active.validAt(System.currentTimeMillis()));
                    assertTrue(active.matchesTargetPublishOwner(pin.owner()));
                    assertArrayEquals(pin.oxiaSessionIdentityDigest(), active.sessionIdentity());
                    assertEquals(expectedPin, catalog.activeRecoveryPin().orElseThrow());
                    assertEquals(floor, catalog.currentFloorRef().orElseThrow());
                    assertTrue(current.sameIdentity(assignments.current(shard).orElseThrow()));
                    catalog.validatePublishedRestoreCandidate(manifest);
                };
                final var config = ShardStoreConfig.defaults(target.resolve("store"));
                try (var restored = new SharedRocksDbResources(config)) {
                    assertEquals(pin, catalog.createRecoveryPin(pin));
                    held.accept(pin);
                    final var coordinator =
                            new CheckpointRestoreCoordinator(config, shard, restored, downloader, catalog, limits);
                    final byte[] identity;
                    try (var installed = installTarget(restorationWorkClasses(), coordinator, download, pin, image)) {
                        identity = installed.metadata().encode();
                        verifyInstalled(installed, manifest, pin);
                        held.accept(pin);
                        assertThrows(IllegalArgumentException.class, () -> installed.requireMigrationIdentity(plan));
                        installed.bindMigrationRecovery(
                                catalog,
                                assignments,
                                current,
                                lease,
                                pin,
                                System::currentTimeMillis,
                                () -> held.accept(pin),
                                recoveryBudget());
                        inspect.accept(installed, current);
                        held.accept(pin);
                    }
                    assertEquals(0, restored.registeredPhysicalUsageSources());
                    catalog.releaseRecoveryPin(pin);
                    try (var reopened = ShardStore.openTarget(config, shard, restored)) {
                        assertArrayEquals(identity, reopened.metadata().encode());
                        verifyInstalled(reopened, manifest, pin);
                        assertThrows(IllegalArgumentException.class, () -> reopened.requireMigrationIdentity(plan));
                        assertEquals(
                                "RecoveryPin has no exact durable Catalog admission",
                                assertThrows(
                                                IllegalStateException.class,
                                                () -> reopened.bindMigrationRecovery(
                                                        catalog,
                                                        assignments,
                                                        current,
                                                        lease,
                                                        pin,
                                                        System::currentTimeMillis,
                                                        image::requireCurrent,
                                                        recoveryBudget()))
                                        .getMessage());
                        assertThrows(IllegalArgumentException.class, () -> reopened.requireMigrationIdentity(plan));
                        final var localPin = new RecoveryPin(
                                Arrays.copyOf(Bytes.sha256(pin.pinId()), 16),
                                pin.shard(),
                                pin.owner(),
                                reopened.recoveryMetadata().lineageBase(),
                                floor,
                                floor.catalogGeneration(),
                                recoverySession);
                        assertEquals(localPin, catalog.createRecoveryPin(localPin));
                        try {
                            reopened.bindMigrationRecovery(
                                    catalog,
                                    assignments,
                                    current,
                                    lease,
                                    localPin,
                                    System::currentTimeMillis,
                                    () -> held.accept(localPin),
                                    recoveryBudget());
                            inspect.accept(reopened, current);
                            held.accept(localPin);
                            if (!child) {
                                // Expiry during the final external protection check must not preserve the old binding.
                                final var nanos = new java.util.concurrent.atomic.AtomicLong();
                                final var deadline = new BoundedReadBudget(8192, 16 << 20, 100, nanos::get);
                                assertThrows(
                                        com.nereusstream.delay.store.ReadIncompleteException.class,
                                        () -> reopened.bindMigrationRecovery(
                                                catalog,
                                                assignments,
                                                current,
                                                lease,
                                                localPin,
                                                System::currentTimeMillis,
                                                () -> {
                                                    held.accept(localPin);
                                                    if (deadline.actualRecords() > 0) {
                                                        nanos.set(100);
                                                    }
                                                },
                                                deadline));
                                assertEquals(BoundedReadBudget.Exhaustion.ELAPSED, deadline.exhaustion());
                                assertThrows(
                                        IllegalArgumentException.class, () -> reopened.requireMigrationIdentity(plan));
                            }
                        } finally {
                            catalog.releaseRecoveryPin(localPin);
                        }
                    }
                    assertEquals(0, restored.registeredPhysicalUsageSources());
                } finally {
                    if (catalog.activeRecoveryPin().filter(pin::equals).isPresent()) {
                        catalog.releaseRecoveryPin(pin);
                    }
                    assertTrue(catalog.activeRecoveryPin().isEmpty());
                }
            } finally {
                assertTrue(leases.release(lease));
                assertTrue(leases.current(shard).isEmpty());
            }
            return null;
        });
    }

    private static BoundedReadBudget recoveryBudget() {
        return new BoundedReadBudget(8192, 16 << 20, 60_000_000_000L, System::nanoTime);
    }

    private static void verifyInstalled(ShardStore store, CheckpointManifest manifest, RecoveryPin pin) {
        final var metadata = store.metadata();
        final var recovery = store.recoveryMetadata();
        assertNotEquals(manifest.sourceStoreIncarnation(), metadata.storeIncarnationUuid());
        assertArrayEquals(manifest.dbIdentity(), metadata.dbIdentity());
        assertEquals(manifest.appliedShardLogPosition(), store.appliedShardLogPosition());
        assertEquals(manifest.shardMutationSequence(), store.shardMutationSequence());
        assertEquals(
                new RecoveryCandidateRef(
                        RecoveryCandidateKind.LOCAL_STORE,
                        manifest.recoveryLineageId(),
                        manifest.checkpointId(),
                        manifest.manifestSha256(),
                        metadata.storeIncarnation()),
                recovery.lineageBase());
        assertEquals(pin.observedFloor(), recovery.lastObservedFloor());
        assertEquals(
                new RecoveryInstallState(
                        RecoveryInstallPhase.INSTALLED, metadata.storeIncarnation(), manifest.checkpointId()),
                recovery.installState());
        assertFalse(store.hasReusableRecoveryProof());
    }

    private static WorkerAssignment placement(TargetMigrationPlan plan) {
        final var source = (KafkaSourcePosition) plan.baseline().source();
        final var assignment = new SourceAssignment(
                source.shardId(),
                Bytes.sha256(Bytes.utf8("fixture-assignment"), source.canonicalBytes()),
                1,
                new KafkaActivationBarrier(
                        source.shardId(),
                        source.authenticatedClusterId(),
                        source.nativeTopicUuid(),
                        source.offset() + 1));
        return new WorkerAssignment(
                "migration-worker",
                assignment,
                1,
                Bytes.sha256(Bytes.utf8("fixture-capacity"), plan.oldStore()),
                Bytes.sha256(Bytes.utf8("fixture-route"), plan.scope().canonicalBytes()));
    }
}
