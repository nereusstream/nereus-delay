package com.nereusstream.delay.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import com.nereusstream.delay.ownership.SourceReplayEntry;
import com.nereusstream.delay.ownership.SourceReplayMutation;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PayloadForPublish;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.ResolvedPayload;
import com.nereusstream.delay.protocol.RetryPolicySemantic;
import com.nereusstream.delay.protocol.RouteIncarnation;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetMigrationPlan;
import com.nereusstream.delay.runtime.MigratedKafkaPublication;
import com.nereusstream.delay.runtime.TargetClaimRecord;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Isolated K1 input log for the Store recovery test. Management and deployment authority remain local fixtures. */
public class TargetMigrationColdRecoveryRealKafkaTest {
    @Test
    @Tag("real-service")
    void rebuildsShadowFromCommittedSourceAfterActivation(@TempDir Path tempDir) throws Exception {
        try (var log = new KafkaLog(3)) { // Schedule, TIME_FENCE and A2
            LegacyCheckpointImageInspectorTest.recoverActivatedMigration(tempDir, log);
        }
    }

    @Test
    @Tag("real-service")
    void publishesImportedOrdinaryMessageAfterActivation(@TempDir Path tempDir) throws Exception {
        try (var log = new OrdinaryKafkaLog()) {
            LegacyCheckpointImageInspectorTest.publishAfterMigration(tempDir, log);
            log.requirePublishedHistory();
        }
    }

    @Test
    @Tag("real-service")
    void settlesRetainedGenerationAfterOriginalWriterExit(@TempDir Path tempDir) throws Exception {
        try (var log = new SettlementKafkaLog()) {
            LegacyCheckpointImageInspectorTest.settleRetained(tempDir, log);
        }
    }

    private static final class SettlementKafkaLog extends KafkaLog
            implements LegacyCheckpointImageInspectorTest.SettlementLog {
        SettlementKafkaLog() throws Exception {
            super(4, new ShardId(RouteIncarnation.random(), 0), "-settle"); // Writer exits at Cancel, before C.
        }

        @Override
        public CanonicalTargetPartition target() {
            return broker.target();
        }

        @Override
        public void requireUnusedTarget() throws Exception {
            broker.requireUnusedTarget();
        }

        @Override
        public KafkaSourcePosition appendManagement(SystemMutation mutation, Runnable current) throws Exception {
            current.run();
            final var position = remember(broker.appendRecovery(mutation, current));
            current.run();
            return position;
        }

        @Override
        public SourceReplayEntry fetch(long offset) throws Exception {
            return fetchAt(offset, sourceCount());
        }
    }

    public abstract static class ManagedLog extends KafkaLog implements LegacyCheckpointImageInspectorTest.ManagedLog {
        protected ManagedLog(ShardId shard) throws Exception {
            super(4, shard);
        }

        protected final void migrate(Path directory) throws Exception {
            LegacyCheckpointImageInspectorTest.publishAfterMigration(directory, this);
        }
    }

    static class KafkaLog implements LegacyCheckpointImageInspectorTest.MigrationLog, AutoCloseable {
        private final ShardId shard;
        private final List<KafkaSourcePosition> positions = new ArrayList<>();
        private final int initialCut;
        protected final TargetBaselineKafkaBroker broker;

        KafkaLog(int initialCut) throws Exception {
            this(initialCut, new ShardId(RouteIncarnation.random(), 0));
        }

        KafkaLog(int initialCut, ShardId shard) throws Exception {
            this(initialCut, shard, "");
        }

        KafkaLog(int initialCut, ShardId shard, String suffix) throws Exception {
            this.shard = shard;
            this.initialCut = initialCut;
            TargetBaselineKafkaBroker.requireSourceSdk(Path.of(required("kafkaClientJar")));
            broker = new TargetBaselineKafkaBroker(
                    required("kafkaBootstrap"),
                    required("kafkaSourceTopic") + suffix,
                    required("kafkaTargetTopic") + suffix,
                    shard);
        }

        @Override
        public ShardId shard() {
            return shard;
        }

        @Override
        public KafkaSourcePosition append(PreparedCommand command) throws Exception {
            broker.requireOpen();
            return remember(broker.append(command));
        }

        @Override
        public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
            broker.requireOpen();
            return remember(broker.append(mutation));
        }

        final int sourceCount() {
            return positions.size();
        }

        final KafkaSourcePosition remember(KafkaSourcePosition position) {
            assertEquals(positions.size(), position.offset());
            positions.add(position);
            return position;
        }

        @Override
        public void closeWriter() {
            broker.closeSourceWriter();
            assertEquals(initialCut, positions.size());
        }

        @Override
        public SourceReplayEntry fetch(long offset) throws Exception {
            return fetchAt(offset, initialCut);
        }

        final SourceReplayEntry fetchAt(long offset, int cut) throws Exception {
            final var entry = broker.fetchSourceAfterWriterExit(offset, cut);
            assertArrayEquals(
                    positions.get(Math.toIntExact(offset)).canonicalBytes(),
                    entry.position().canonicalBytes());
            System.out.println("Cold read_committed Fetch LSO=" + cut + " " + entry.position());
            return entry;
        }

        @Override
        public void close() {
            broker.close();
        }
    }

    private static final class OrdinaryKafkaLog extends KafkaLog
            implements LegacyCheckpointImageInspectorTest.OrdinaryLog {
        private final List<SourceReplayMutation> published = new ArrayList<>();

        OrdinaryKafkaLog() throws Exception {
            super(4); // Trust activation, Prepare, Commit and A2
        }

        @Override
        public CanonicalTargetPartition target() {
            return broker.target();
        }

        @Override
        public SystemMutation publish(
                ShardStore store,
                TargetStoreBackend backend,
                TargetMigrationPlan plan,
                TargetClaimRecord claim,
                ProfileSemanticEnvelope destination,
                ProfileSemanticEnvelope capability,
                Runnable guard,
                BiConsumer<SystemMutation, KafkaSourcePosition> shadow,
                RetryPolicySemantic retry,
                PayloadForPublish payload,
                ResolvedPayload resolved)
                throws Exception {
            return MigratedKafkaPublication.publish(
                    broker,
                    store,
                    backend,
                    plan.scope(),
                    plan.newLineage(),
                    claim,
                    destination,
                    capability,
                    guard,
                    (mutation, at) -> {
                        assertEquals(4 + published.size(), at.offset());
                        shadow.accept(mutation, at);
                        published.add(new SourceReplayMutation(mutation, at, null, null));
                    },
                    retry,
                    payload,
                    resolved);
        }

        void requirePublishedHistory() throws Exception {
            final var types = List.of(
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    SystemMutationType.TARGET_PUBLISH_ADMISSION,
                    SystemMutationType.PUBLISH_OUTCOME);
            assertEquals(types.size(), published.size());
            for (int i = 0; i < types.size(); i++) {
                final var actual =
                        assertInstanceOf(SourceReplayMutation.class, broker.fetchSourceAfterWriterExit(4 + i, 7));
                final var expected = published.get(i);
                assertEquals(types.get(i), actual.mutation().type());
                assertArrayEquals(
                        expected.position().canonicalBytes(), actual.position().canonicalBytes());
                assertArrayEquals(
                        expected.mutation().encodeFrame(), actual.mutation().encodeFrame());
                System.out.println("Published read_committed Fetch LSO=7 "
                        + actual.mutation().type() + " " + actual.position());
            }
        }
    }

    private static String required(String key) {
        final var value = System.getProperty("nereus.delay." + key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("missing real-service property " + key);
        }
        return value;
    }
}
