package com.nereusstream.delay.ownership;

import static com.nereusstream.delay.store.TargetCheckpointCandidateTestBridge.readerInitializationFixture;
import static com.nereusstream.delay.store.TargetCheckpointCandidateTestBridge.withManagedClient;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CheckpointUploadIntent;
import com.nereusstream.delay.protocol.CheckpointUploadState;
import com.nereusstream.delay.protocol.KafkaActivationBarrier;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.RecoveryCandidateKind;
import com.nereusstream.delay.protocol.RecoveryCandidateRef;
import com.nereusstream.delay.protocol.TargetMigrationPlan;
import com.nereusstream.delay.runtime.TargetMigrationStore;
import com.nereusstream.delay.store.CheckpointManifest;
import com.nereusstream.delay.store.CheckpointManifestLimits;
import com.nereusstream.delay.store.CheckpointPublicationCoordinator;
import com.nereusstream.delay.store.FilesystemCheckpointDownloadAdapter;
import com.nereusstream.delay.store.FilesystemCheckpointUploadAdapter;
import com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend;
import com.nereusstream.delay.store.SharedRocksDbResources;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier.AuthenticatedImage;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.UUID;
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
            BiFunction<Path, CheckpointManifest, AuthenticatedImage> authenticate)
            throws Exception {
        final var prefix = "migration-adoption/" + UUID.randomUUID();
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
