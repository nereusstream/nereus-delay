package com.nereusstream.delay.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import com.nereusstream.delay.ownership.SourceReplayEntry;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.RouteIncarnation;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.nio.file.Path;
import java.util.ArrayList;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Isolated K1 input log for the Store recovery test. Management and deployment authority remain local fixtures. */
class TargetMigrationColdRecoveryRealKafkaTest {
    @Test
    @Tag("real-service")
    void rebuildsShadowFromCommittedSourceAfterActivation(@TempDir Path tempDir) throws Exception {
        TargetBaselineKafkaBroker.requireSourceSdk(Path.of(required("kafkaClientJar")));
        final var shard = new ShardId(RouteIncarnation.random(), 0);
        try (var broker = new TargetBaselineKafkaBroker(
                required("kafkaBootstrap"), required("kafkaSourceTopic"), required("kafkaTargetTopic"), shard)) {
            final var positions = new ArrayList<KafkaSourcePosition>();
            LegacyCheckpointImageInspectorTest.recoverActivatedMigration(
                    tempDir, new LegacyCheckpointImageInspectorTest.MigrationLog() {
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

                        private KafkaSourcePosition remember(KafkaSourcePosition position) {
                            assertEquals(positions.size(), position.offset());
                            positions.add(position);
                            return position;
                        }

                        @Override
                        public void closeWriter() {
                            broker.closeSourceWriter();
                            assertEquals(3, positions.size(), "Schedule, TIME_FENCE and A2");
                        }

                        @Override
                        public SourceReplayEntry fetch(long offset) throws Exception {
                            final var entry = broker.fetchSourceAfterWriterExit(offset, 3);
                            assertArrayEquals(
                                    positions.get(Math.toIntExact(offset)).canonicalBytes(),
                                    entry.position().canonicalBytes());
                            System.out.println("Cold read_committed Fetch LSO=3 " + entry.position());
                            return entry;
                        }
                    });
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
