package com.nereusstream.delay.ownership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.runtime.TargetPublishRecoveryDiscovery;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.ShardStore;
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
