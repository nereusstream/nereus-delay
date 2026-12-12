package com.nereusstream.delay.ownership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.runtime.TargetPublishRecoveryDiscovery;
import com.nereusstream.delay.runtime.TargetStoreBootstrap;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.TargetCheckpointCandidateTestBridge;
import com.nereusstream.delay.store.TargetCheckpointDependencies;
import com.nereusstream.delay.store.TargetCheckpointDependencies.AdmissionImage;
import com.nereusstream.delay.store.TargetCheckpointDependencies.ControlImage;
import com.nereusstream.delay.store.TargetCheckpointDependencies.OutcomeImage;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetAdmissionHistory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** The actual Source component under the acquired lease. No Worker, frame reservation or publication capability. */
public final class CheckpointHistoryTestBridge {
    private CheckpointHistoryTestBridge() {}

    public static TargetStoreBootstrap.RecoveryHistory recoveryHistory(
            ShardStore store,
            TargetCheckpointCandidateTestBridge.PublishedRecovery recovery,
            OwnerIdentity identity,
            OwnerLease retired,
            TargetCheckpointDependencies dependencies,
            TargetCheckpointSemanticSnapshot.Limits semantics,
            Supplier<BoundedReadBudget> budgets,
            Runnable current,
            Supplier<TargetSourceRecoveryInputs.OutcomeCut> originals) {
        final var proof = dependencies.root();
        final var lease = recovery.acquiring();
        final var assignment = recovery.assignment();
        final long reserved = 4L << 20;
        final var supplied = new java.util.concurrent.atomic.AtomicReference<TargetSourceRecoveryInputs.OutcomeCut>();
        final var history = new TargetSourceRecoveryInputs.OutcomeHistory() {
            public long reservedBytes() {
                return reserved;
            }

            public TargetSourceRecoveryInputs.OutcomeCut load(
                    TargetSourceRecoveryInputs.HistoryRequest request, Runnable guard) {
                assertFalse(Thread.holdsLock(store));
                guard.run();
                assertEquals(proof.source(), request.source());
                assertEquals(proof.mutationSequence(), request.sequence());
                assertEquals(reserved, request.remainingBytes());
                assertTrue(request.remainingReadRecords() >= 4);
                assertTrue(request.remainingReadBytes() >= request.maximumFrameBytes());
                final var cut = originals.get();
                assertTrue(supplied.compareAndSet(null, cut));
                guard.run();
                return cut;
            }
        };
        final var admissions = new TargetCheckpointAdmissionInputs.Limits(1, semantics.maximumAdmissionFrameBytes());
        final var outcomes = new TargetCheckpointOutcomeInputs.Limits(3, semantics.maximumBytes());
        final var lineage = proof.root().recoveryLineage();
        final var shortHold = assertThrows(
                IllegalArgumentException.class,
                () -> new TargetRecoveryOutcomeHistory(
                        store,
                        assignment,
                        lease,
                        identity,
                        lineage,
                        history,
                        reserved - 1,
                        1 << 20,
                        admissions,
                        outcomes,
                        semantics,
                        current));
        assertTrue(shortHold.getMessage().contains("reserved input bytes"));
        final var bound = new TargetRecoveryOutcomeHistory(
                store,
                assignment,
                lease,
                identity,
                lineage,
                history,
                reserved,
                1 << 20,
                admissions,
                outcomes,
                semantics,
                current);
        final var empty = new BoundedReadBudget(1, reserved, 60_000_000_000L, System::nanoTime);
        assertTrue(empty.tryCharge(1, 1));
        assertThrows(
                com.nereusstream.delay.store.ReadIncompleteException.class,
                () -> bound.load(proof.source(), proof.mutationSequence(), empty, current));
        assertTrue(supplied.get() == null);
        bound.load(proof.source(), proof.mutationSequence(), budgets.get(), current);
        final var held = TargetRecoveryOutcomeHistory.forAudit(bound, store, assignment, lease);
        assertThrows(
                IllegalStateException.class,
                () -> TargetRecoveryOutcomeHistory.forAudit(bound, store, assignment, retired));
        bound.load(proof.source(), proof.mutationSequence(), budgets.get(), current);
        assertEquals(held, TargetRecoveryOutcomeHistory.forAudit(bound, store, assignment, lease));
        assertEquals(1, held.originals().admissions().size());
        assertEquals(3, held.originals().outcomes().size());

        // Exercise only the provider's cumulative reservation at the actual historical first stamps.
        // Neither prefix is the installed image. Only the complete @8 cut above enters its live audit.
        final var verified = supplied.get();
        final var stamps = dependencies.outcomeResults().stream()
                .map(first -> first.mutation())
                .sorted(java.util.Comparator.comparing(stamp -> stamp.source()))
                .toList();
        final var opened = stamps.get(0);
        final var barrier = stamps.get(1);
        assertEquals(6, ((KafkaSourcePosition) opened.source()).offset());
        assertEquals(7, ((KafkaSourcePosition) barrier.source()).offset());
        final long charge = verified.retainedBytes();
        for (boolean missingBarrier : new boolean[] {true, false}) {
            final var requested = new ArrayList<Long>();
            final var retained = new TargetSourceRecoveryInputs.OutcomeHistory() {
                public long reservedBytes() {
                    return 2 * charge;
                }

                public TargetSourceRecoveryInputs.OutcomeCut load(
                        TargetSourceRecoveryInputs.HistoryRequest request, Runnable guard) {
                    guard.run();
                    requested.add(request.remainingBytes());
                    // Simulate a holder which can only supply the earlier cut when @7 is requested.
                    final var through = missingBarrier || request.sequence() == opened.sequence() ? opened : barrier;
                    return new TargetSourceRecoveryInputs.OutcomeCut(
                            through.source(),
                            through.sequence(),
                            charge,
                            verified.admissions(),
                            verified.outcomes().stream()
                                    .filter(row -> row.original().source().compareTo(through.source()) <= 0)
                                    .toList());
                }
            };
            final var prefix = new TargetRecoveryOutcomeHistory(
                    store,
                    assignment,
                    lease,
                    identity,
                    lineage,
                    retained,
                    reserved,
                    1 << 20,
                    admissions,
                    outcomes,
                    semantics,
                    current);
            prefix.load(opened.source(), opened.sequence(), budgets.get(), current);
            if (missingBarrier) {
                final var missing = assertThrows(
                        IllegalStateException.class,
                        () -> prefix.load(barrier.source(), barrier.sequence(), budgets.get(), current));
                assertTrue(missing.getMessage().contains("requested cut"));
            } else {
                prefix.load(barrier.source(), barrier.sequence(), budgets.get(), current);
                prefix.load(barrier.source(), barrier.sequence(), budgets.get(), current);
                final var full = assertThrows(
                        IllegalStateException.class,
                        () -> prefix.load(proof.source(), proof.mutationSequence(), budgets.get(), current));
                assertTrue(full.getMessage().contains("no retained history bytes"));
            }
            assertEquals(List.of(2 * charge, charge), requested);
        }
        return held;
    }

    /** Bind the actual reopened migration Store and the second live Owner without any restore Pin fixture. */
    public static TargetStoreBootstrap.RecoveryHistory migratedHistory(
            ShardStore store,
            SourceAssignment assignment,
            OwnerLease owner,
            OwnerIdentity identity,
            TargetCheckpointRootVerifier.RootProof proof,
            TargetCheckpointSemanticSnapshot.Limits semantics,
            BoundedReadBudget budget,
            Runnable local,
            Supplier<TargetSourceRecoveryInputs.OutcomeCut> originals) {
        final long reservation = 4L << 20;
        final var history = new TargetSourceRecoveryInputs.OutcomeHistory() {
            public long reservedBytes() {
                return reservation;
            }

            public TargetSourceRecoveryInputs.OutcomeCut load(
                    TargetSourceRecoveryInputs.HistoryRequest request, Runnable guard) {
                assertFalse(Thread.holdsLock(store));
                guard.run();
                assertEquals(proof.source(), request.source());
                assertEquals(proof.mutationSequence(), request.sequence());
                assertTrue(request.remainingReadRecords() >= 3);
                assertTrue(request.remainingReadBytes() >= reservation);
                assertEquals(reservation, request.remainingBytes());
                final var result = originals.get();
                guard.run();
                return result;
            }
        };
        final var bound = new TargetRecoveryOutcomeHistory(
                store,
                assignment,
                owner,
                identity,
                proof.root().recoveryLineage(),
                history,
                reservation,
                1 << 20,
                new TargetCheckpointAdmissionInputs.Limits(1, semantics.maximumAdmissionFrameBytes()),
                new TargetCheckpointOutcomeInputs.Limits(2, semantics.maximumBytes()),
                semantics,
                local);
        bound.load(proof.source(), proof.mutationSequence(), budget, local);
        return TargetRecoveryOutcomeHistory.forAudit(bound, store, assignment, owner);
    }

    public record Captured(
            TargetCheckpointDependencies dependencies,
            List<AdmissionImage> admissions,
            List<OutcomeImage> outcomes,
            List<ControlImage> controls,
            Runnable requireCurrent,
            Runnable requireStale) {}

    public static Captured capture(
            TargetSourceApplyRuntime source,
            ShardStore store,
            Supplier<BoundedReadBudget> reads,
            TargetCheckpointRootVerifier.LedgerAuditLimits limits,
            TargetCheckpointSemanticSnapshot.Limits semantics,
            String bootstrap,
            String topic,
            Runnable current)
            throws Exception {
        final Map<String, Object> config = Map.of(
                "bootstrap.servers",
                bootstrap,
                "isolation.level",
                "read_committed",
                "allow.auto.create.topics",
                false,
                "key.deserializer",
                "org.apache.kafka.common.serialization.ByteArrayDeserializer",
                "value.deserializer",
                "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        final var timeout = Duration.ofSeconds(10);
        final Runnable guard = () -> {
            assertFalse(Thread.holdsLock(store));
            source.requirePublishRecoveryOwner(System::currentTimeMillis);
            current.run();
        };
        final var before = store.latestSequenceNumber();
        try (var pool = new ThreadPoolExecutor(
                1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(1), new ThreadPoolExecutor.AbortPolicy())) {
            final TargetCheckpointAdmissionInputs.History admissions =
                    ref -> KafkaClientArtifactTargetAdmissionHistory.readAdmissionAsync(
                            config, topic, ref, timeout, guard, pool);
            final TargetCheckpointOutcomeInputs.History outcomes =
                    ref -> KafkaClientArtifactTargetAdmissionHistory.readOutcomeAsync(
                            config, topic, ref, timeout, guard, pool);
            final TargetCheckpointControlInputs.History controls =
                    ref -> KafkaClientArtifactTargetAdmissionHistory.readControlAsync(
                            config, topic, ref, timeout, guard, pool);
            final var page = source.discoverCheckpointInputs(reads.get(), null, 1, System::currentTimeMillis);
            assertEquals(1, page.entries().size());
            final var ref = page.entries().getFirst();
            final var admitted = new TargetCheckpointAdmissionInputs.Input(ref, load(admissions.load(ref), pool));
            final var last =
                    source.discoverCheckpointInputs(reads.get(), page.continuation(), 1, System::currentTimeMillis);
            assertTrue(last.complete());
            assertTrue(last.entries().isEmpty());
            final var cursor = last.continuation();
            final var count = assertThrows(
                    IllegalArgumentException.class,
                    () -> source.checkpointOutcomes(reads.get(), limits, 2, cursor, System::currentTimeMillis));
            assertTrue(count.getMessage().contains("input count"));
            final var shortPoints = new TargetCheckpointRootVerifier.LedgerAuditLimits(
                    limits.maxRecords(), limits.maxKeyValueBytes(), 2, limits.maxPointReadBytes());
            final var points = assertThrows(
                    IllegalArgumentException.class,
                    () -> source.checkpointOutcomes(reads.get(), shortPoints, 3, cursor, System::currentTimeMillis));
            assertTrue(points.getMessage().contains("point-read budget"));
            final var located = source.checkpointOutcomes(reads.get(), limits, 3, cursor, System::currentTimeMillis);
            assertEquals(3, located.references().size());
            final var loaded = new ArrayList<OutcomeImage>();
            for (var selected : located.references()) {
                source.requireCheckpointInputsCurrent(reads.get(), cursor, System::currentTimeMillis);
                final var image = load(outcomes.load(selected), pool);
                source.requireCheckpointInputsCurrent(reads.get(), cursor, System::currentTimeMillis);
                loaded.add(new OutcomeImage(selected.source(), selected.requireImage(image, selected.source())));
            }
            assertEquals(
                    List.of(6L, 7L, 8L),
                    loaded.stream()
                            .map(input -> ((KafkaSourcePosition) input.source()).offset())
                            .sorted()
                            .toList());
            final var missing = new TargetCheckpointRootVerifier.CollectedHistory(
                    List.of(admitted), loaded.subList(0, 2), semantics);
            final var rejected = assertThrows(
                    IllegalArgumentException.class,
                    () -> source.captureCheckpointControlInputs(
                            reads.get(), limits, System::currentTimeMillis, located, missing));
            assertTrue(rejected.getMessage().contains("every original input"));
            final var original = boundedHistory(admitted, loaded);
            final var cut = source.captureCheckpointControlInputs(
                    reads.get(), limits, System::currentTimeMillis, located, original);
            final Runnable check =
                    () -> source.requireCheckpointControlInputsCurrent(reads.get(), cut, System::currentTimeMillis);
            final var verified = new ArrayList<ControlImage>();
            for (var selected : cut.dependencies().controlReferences()) {
                check.run();
                final var image = load(controls.load(selected), pool);
                check.run();
                verified.add(new ControlImage(selected.source(), selected.requireImage(image, selected.source())));
            }
            assertEquals(4, verified.size());
            assertEquals(before, store.latestSequenceNumber());
            return new Captured(
                    cut.dependencies(),
                    List.of(new AdmissionImage(ref.source(), admitted.image())),
                    List.copyOf(loaded),
                    List.copyOf(verified),
                    check,
                    () -> {
                        assertThrows(
                                TargetPublishRecoveryDiscovery.StaleCursor.class,
                                () -> source.captureCheckpointControlInputs(
                                        reads.get(), limits, System::currentTimeMillis, located, original));
                        assertThrows(IllegalStateException.class, check::run);
                    });
        }
    }

    private static TargetCheckpointRootVerifier.CollectedHistory boundedHistory(
            TargetCheckpointAdmissionInputs.Input admitted, List<OutcomeImage> loaded) {
        final int total = new AdmissionImage(admitted.reference().source(), admitted.image()).canonicalBytes().length
                + loaded.stream()
                        .mapToInt(image -> image.canonicalBytes().length)
                        .sum();
        final var first = List.of(admitted);
        final int frame = admitted.image().encodeFrame().length;
        assertThrows(
                IllegalArgumentException.class,
                () -> new TargetCheckpointRootVerifier.CollectedHistory(
                        first, loaded, new TargetCheckpointSemanticSnapshot.Limits(3, total, frame)));
        final var bytes = assertThrows(
                IllegalArgumentException.class,
                () -> new TargetCheckpointRootVerifier.CollectedHistory(
                        first, loaded, new TargetCheckpointSemanticSnapshot.Limits(4, total - 1, frame)));
        assertTrue(bytes.getMessage().contains("byte bound"));
        final var admission = assertThrows(
                IllegalArgumentException.class,
                () -> new TargetCheckpointRootVerifier.CollectedHistory(
                        first, loaded, new TargetCheckpointSemanticSnapshot.Limits(4, total, frame - 1)));
        assertTrue(admission.getMessage().contains("Admission frame bound"));
        return new TargetCheckpointRootVerifier.CollectedHistory(
                first, loaded, new TargetCheckpointSemanticSnapshot.Limits(4, total, frame));
    }

    private static SystemMutation load(CompletableFuture<SystemMutation> future, ThreadPoolExecutor pool)
            throws Exception {
        final var image = future.get(15, TimeUnit.SECONDS);
        pool.submit(() -> {}).get(5, TimeUnit.SECONDS);
        assertTrue(CheckpointInputFuture.ioExited(future));
        return image;
    }
}
