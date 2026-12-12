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
import com.nereusstream.delay.protocol.PulsarActivationBarrier;
import com.nereusstream.delay.protocol.PulsarSourcePosition;
import com.nereusstream.delay.protocol.RecoveryCandidateKind;
import com.nereusstream.delay.protocol.RecoveryCandidateRef;
import com.nereusstream.delay.protocol.RecoveryInstallPhase;
import com.nereusstream.delay.protocol.RecoveryInstallState;
import com.nereusstream.delay.protocol.RecoveryPin;
import com.nereusstream.delay.protocol.RouteSnapshot;
import com.nereusstream.delay.protocol.ShardId;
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
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;

/** A real Catalog/assignment handoff with a controlled placement, reader set and filesystem object store. */
public final class MigrationOxiaAdoption {
    private MigrationOxiaAdoption() {}

    private record InterruptedAfterCatalog(byte[] session, CheckpointUploadIntent published, byte[] receipt) {}

    public static PulsarSourcePosition pulsarPosition(ShardId shard, long now) {
        final var barrier = PulsarSourceReactivationTest.barrier(shard, 11);
        return new PulsarSourcePosition(
                shard,
                barrier.brokerResourceIncarnation(),
                barrier.physicalTopic(),
                barrier.ledgerId(),
                barrier.entryId(),
                barrier.normalizedLastBatchIndex(),
                barrier.batchSize(),
                PulsarSourcePosition.EntryKind.NON_BATCH,
                now);
    }

    public static RouteSnapshot pulsarRoute(TargetMigrationPlan plan) {
        final var shard = plan.scope().shard();
        final var source = plan.baseline().source();
        final long now = source.brokerPersistenceTimeEpochMs();
        assertEquals(pulsarPosition(shard, now), source);
        return PulsarSourceReactivationTest.route(
                shard.routeIncarnation(),
                PulsarSourceReactivationTest.barrier(shard, 11),
                1,
                plan.scope().tenantScope(),
                now);
    }

    public static void verify(
            SharedRocksDbResources resources,
            TargetMigrationStore.Activated applied,
            CheckpointUploadIntent pending,
            AuthenticatedImage image,
            CheckpointManifestLimits limits,
            Path objectRoot,
            BiFunction<Path, CheckpointManifest, AuthenticatedImage> authenticate,
            String prefix,
            RouteSnapshot pulsarRoute)
            throws Exception {
        final var root = applied.migration();
        final var store = applied.candidate().store();
        final var shard = root.plan().scope().shard();
        final var placement = placement(root.plan(), pulsarRoute);
        final long before = store.latestSequenceNumber();
        assertEquals(root.activatedAt().source(), image.manifest().appliedShardLogPosition());
        assertEquals(root.activatedAt().sequence(), image.manifest().shardMutationSequence());
        final var gap = withManagedClient(resources, image::requireCurrent, session -> {
            final var assignments = new OxiaSyncWorkerAssignmentBackend(session, prefix);
            final var previous = assignments.publish(placement, 0);
            assertEquals(1, previous.revision());
            if (pulsarRoute != null) {
                previous.requireRouteProjection(pulsarRoute);
            }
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
            BiConsumer<ShardStore, WorkerAssignmentAuthority.Publication> inspect,
            RouteSnapshot pulsarRoute,
            Path settlementProof)
            throws Exception {
        withManagedClient(resources, prefix, resources::requireRuntimeBusinessAdmission, session -> {
            final var shard = plan.scope().shard();
            final var assignments = new OxiaSyncWorkerAssignmentBackend(session, prefix);
            final var current = assignments.current(shard).orElseThrow();
            final var receipt = current.migration();
            assertEquals(2, current.revision());
            assertEquals(placement(plan, pulsarRoute), current.assignment());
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
                if (pulsarRoute != null) {
                    assertFalse(child);
                    current.requireRouteProjection(pulsarRoute);
                }
                // The settlement child is recovered directly, without the earlier install of its A parent.
                final long generation = pulsarRoute != null ? 2 : child && settlementProof == null ? 4 : 3;
                final var floor = catalog.advanceFloor(manifest.checkpointId(), generation, manifest.evidenceCursors());
                assertEquals(generation + 1, floor.catalogGeneration());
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
                    final var work = restorationWorkClasses();
                    if (settlementProof != null) {
                        assertTrue(child);
                        final var withheld = settlementProof.resolveSibling("missing-settlement-proof");
                        moveProof(settlementProof, withheld);
                        try {
                            final var denied = assertThrows(
                                    AssertionError.class, () -> installTarget(work, coordinator, download, pin, image));
                            assertEquals("published Target restore failed", denied.getMessage());
                            Throwable cause = denied;
                            while (cause.getCause() != null) {
                                cause = cause.getCause();
                            }
                            assertTrue(cause instanceof NoSuchFileException, denied::toString);
                            assertEquals(settlementProof.toString(), ((NoSuchFileException) cause).getFile());
                            final var root = config.rootPath()
                                    .resolve("shards")
                                    .resolve(shard.routeIncarnation().uuid().toString())
                                    .resolve(Integer.toUnsignedString(shard.partition()));
                            assertFalse(Files.exists(root.resolve("ACTIVE")));
                            assertFalse(Files.exists(root.resolve("install-intents")));
                            assertEquals(0, restored.registeredPhysicalUsageSources());
                            held.accept(pin);
                            System.out.println(
                                    "Settlement noFuture unavailable at child installation, no ACTIVE or intent");
                        } finally {
                            moveProof(withheld, settlementProof);
                        }
                    }
                    final byte[] identity;
                    try (var installed = installTarget(work, coordinator, download, pin, image)) {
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
                        if (pulsarRoute != null) {
                            reactivatePulsar(
                                    installed,
                                    config,
                                    restored,
                                    image,
                                    pulsarRoute,
                                    catalog,
                                    assignments,
                                    current,
                                    leases,
                                    lease,
                                    pin,
                                    inspect);
                            return null;
                        }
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
                if (pulsarRoute == null
                        || leases.current(shard).filter(lease::sameIdentity).isPresent()) {
                    assertTrue(leases.release(lease));
                }
                assertTrue(leases.current(shard).isEmpty());
            }
            return null;
        });
    }

    private static void moveProof(Path from, Path to) {
        try {
            Files.move(from, to);
        } catch (java.io.IOException failed) {
            throw new java.io.UncheckedIOException(failed);
        }
    }

    /** Controlled P1 generation, actual Store close, assignment/lease CAS and ephemeral Pin replacement. */
    private static void reactivatePulsar(
            ShardStore installed,
            ShardStoreConfig config,
            SharedRocksDbResources resources,
            AuthenticatedImage image,
            RouteSnapshot route,
            OxiaSyncCheckpointPublicationBackend catalog,
            OxiaSyncWorkerAssignmentBackend assignments,
            WorkerAssignmentAuthority.Publication previous,
            OxiaOwnerLeaseStore leases,
            OwnerLease lease,
            RecoveryPin pin,
            BiConsumer<ShardStore, WorkerAssignmentAuthority.Publication> inspect) {
        final var shard = lease.shardId();
        final var worker = previous.assignment();
        final var source = worker.sourceAssignment();
        final var plan = previous.migration().plan();
        final var root = TargetMigrationStore.readNative(installed, recoveryBudget());
        final var cut = installed.appliedShardLogPosition();
        final long sequence = installed.latestSequenceNumber();
        assertEquals(worker.workerId(), lease.ownerId());
        assertEquals(ShardLifecycleState.ACQUIRING, lease.state());
        previous.requireRouteProjection(route);
        final var fenced =
                leases.transitionOrRead(lease, ShardLifecycleState.FENCED).orElseThrow();
        final var frozen = installed.freezeTargetSourceCut(cut, sequence);
        assertThrows(IllegalStateException.class, installed::latestSequenceNumber);
        assertThrows(IllegalStateException.class, installed::appliedShardLogPosition);
        frozen.requireWriterExit(installed);
        assertThrows(IllegalStateException.class, () -> frozen.requireReopened(installed, installed));
        frozen.closeOriginal();
        assertThrows(IllegalStateException.class, () -> frozen.requireWriterExit(installed));
        assertTrue(frozen.originalClosed());
        assertEquals(0, resources.registeredPhysicalUsageSources());
        assertThrows(IllegalStateException.class, () -> installed.requireMigrationIdentity(plan));

        final var original = (PulsarActivationBarrier) source.activationBarrier();
        final var barrier =
                PulsarSourceReactivationTest.barrier(shard, original.guardedSourceConnectionGeneration() + 1);
        final var successor = TargetWorkerSourceStartup.PulsarPreparation.successorAssignment(worker, barrier);
        final var transition =
                new PulsarSourceReactivation(route.snapshotDigest(), source, successor.sourceAssignment());
        final var handoff =
                new PulsarSourceReactivationCoordinator.FencedPlan(previous, lease, fenced, transition, route);
        final var coordinator = new PulsarSourceReactivationCoordinator(
                PulsarSourceReactivationTest.provider(route), assignments, leases);
        final var published = coordinator.publishSuccessor(handoff, successor, () -> {
            frozen.requireCurrent();
            assertTrue(frozen.originalClosed());
            final var active = leases.current(shard).orElseThrow();
            assertTrue(fenced.sameIdentity(active));
            assertEquals(ShardLifecycleState.FENCED, active.state());
            assertTrue(active.validAt(System.currentTimeMillis()));
            assertTrue(previous.sameIdentity(assignments.current(shard).orElseThrow()));
            assertEquals(pin, catalog.activeRecoveryPin().orElseThrow());
        });
        assertTrue(leases.current(shard).isEmpty());
        assertEquals(previous.revision() + 1, published.revision());
        assertArrayEquals(previous.digest(), published.reactivation().previousPublicationDigest());
        assertArrayEquals(
                previous.migration().canonicalBytes(), published.migration().canonicalBytes());
        assertEquals(barrier, published.assignment().sourceAssignment().activationBarrier());
        published.requireRouteProjection(route);
        final var acquired = coordinator.acquireSuccessor(
                handoff, published, worker.workerId(), lease.sessionIdentity(), System.currentTimeMillis(), 60_000);
        try {
            assertEquals(ShardLifecycleState.ACQUIRING, acquired.state());
            assertTrue(Long.compareUnsigned(acquired.ownerEpoch(), lease.ownerEpoch()) > 0);
            assertFalse(Arrays.equals(lease.leaseToken(), acquired.leaseToken()));
            assertArrayEquals(successor.sourceAssignment().assignmentId(), acquired.sourceAssignmentId());
            assertEquals(source.assignmentEpoch() + 1, acquired.sourceAssignmentEpoch());
            assertArrayEquals(lease.sessionIdentity(), acquired.sessionIdentity());
            final var replacement = new RecoveryPin(
                    Arrays.copyOf(Bytes.sha256(pin.pinId(), acquired.leaseToken()), 16),
                    pin.shard(),
                    new OwnerIdentity(
                            pin.owner().deploymentId(),
                            pin.owner().workerRunId(),
                            acquired.ownerEpoch(),
                            acquired.leaseToken()),
                    pin.candidate(),
                    pin.observedFloor(),
                    pin.observedCatalogGeneration(),
                    acquired.sessionIdentity());
            try {
                assertEquals(replacement, catalog.replaceRecoveryPin(pin, replacement));
                final Runnable held = () -> {
                    image.requireCurrent();
                    frozen.requireCurrent();
                    final var active = leases.current(shard).orElseThrow();
                    assertTrue(acquired.sameIdentity(active));
                    assertEquals(ShardLifecycleState.ACQUIRING, active.state());
                    assertTrue(active.validAt(System.currentTimeMillis()));
                    assertTrue(active.matchesTargetPublishOwner(replacement.owner()));
                    assertEquals(replacement, catalog.activeRecoveryPin().orElseThrow());
                    assertEquals(
                            replacement.observedFloor(),
                            catalog.currentFloorRef().orElseThrow());
                    assertTrue(published.sameIdentity(assignments.current(shard).orElseThrow()));
                    catalog.requireMigration(published.migration(), image.manifest());
                };
                held.run();
                try (var reopened = ShardStore.openTarget(config, shard, resources)) {
                    frozen.requireReopened(installed, reopened);
                    assertThrows(IllegalStateException.class, () -> frozen.requireReopened(reopened, reopened));
                    verifyInstalled(reopened, image.manifest(), replacement);
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> published.requireMigration(reopened.metadata(), root));
                    assertThrows(IllegalArgumentException.class, () -> reopened.requireMigrationIdentity(plan));
                    final long before = reopened.latestSequenceNumber();
                    // Replace exactly one successor credential at a time with its original predecessor.
                    record Stale(
                            WorkerAssignmentAuthority.Publication publication, OwnerLease lease, RecoveryPin pin) {}
                    for (var stale : List.of(
                            new Stale(previous, acquired, replacement),
                            new Stale(published, lease, replacement),
                            new Stale(published, acquired, pin))) {
                        assertThrows(
                                IllegalStateException.class,
                                () -> reopened.bindMigrationRecovery(
                                        catalog,
                                        assignments,
                                        stale.publication(),
                                        stale.lease(),
                                        stale.pin(),
                                        System::currentTimeMillis,
                                        image::requireCurrent,
                                        recoveryBudget()));
                        assertThrows(IllegalArgumentException.class, () -> reopened.requireMigrationIdentity(plan));
                    }
                    reopened.bindMigrationRecovery(
                            catalog,
                            assignments,
                            published,
                            acquired,
                            replacement,
                            System::currentTimeMillis,
                            held,
                            recoveryBudget());
                    reopened.requireMigrationAdoption(published, root);
                    assertThrows(IllegalStateException.class, () -> reopened.requireMigrationAdoption(previous, root));
                    inspect.accept(reopened, published);
                    assertEquals(before, reopened.latestSequenceNumber());
                    held.run();
                }
                assertEquals(0, resources.registeredPhysicalUsageSources());
            } finally {
                if (catalog.activeRecoveryPin().filter(replacement::equals).isPresent()) {
                    catalog.releaseRecoveryPin(replacement);
                }
            }
        } finally {
            assertTrue(leases.release(acquired));
        }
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

    private static WorkerAssignment placement(TargetMigrationPlan plan, RouteSnapshot pulsarRoute) {
        if (pulsarRoute != null) {
            final var cut = plan.baseline().source();
            final var projected = RouteSourceAssignmentFactory.fromRoute(
                    pulsarRoute,
                    cut.shardId().partition(),
                    Bytes.sha256(Bytes.utf8("fixture-assignment"), cut.canonicalBytes()),
                    1);
            assertArrayEquals(plan.scope().tenantScope(), pulsarRoute.tenantRoutingScope());
            assertTrue(projected.activationBarrier().reachedBy(cut));
            return new WorkerAssignment(
                    "published-target-recovery",
                    projected,
                    1,
                    Bytes.sha256(Bytes.utf8("fixture-capacity"), plan.oldStore()),
                    pulsarRoute.snapshotDigest());
        }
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
