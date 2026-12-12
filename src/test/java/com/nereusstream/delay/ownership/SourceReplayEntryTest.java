package com.nereusstream.delay.ownership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.KafkaActivationBarrier;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OrderingMode;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.RouteIncarnation;
import com.nereusstream.delay.protocol.ScheduleIntent;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.scheduler.WorkClassExecutionRegistry;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.SharedRocksDbResources;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class SourceReplayEntryTest {
    @Test
    void commandReplayRecordRequiresThePositionShard() {
        final ShardId commandShard = new ShardId(RouteIncarnation.random(), 1);
        final ShardId positionShard = new ShardId(RouteIncarnation.random(), 1);
        final PreparedCommand command = PreparedCommand.schedule(
                commandShard,
                new ScheduleIntent(
                        com.nereusstream.delay.protocol.DestinationLaneId.derive(
                                Bytes.utf8("replay-entry-command-lane")),
                        2_000,
                        5_000,
                        OrderingMode.BEST_EFFORT,
                        Bytes.utf8("payload")),
                9_000);
        assertThrows(
                IllegalArgumentException.class,
                () -> new SourceReplayRecord(command, kafkaPosition(positionShard), null, null));
    }

    @Test
    void mutationReplayRecordRequiresThePositionShard() throws Exception {
        final ShardId mutationShard = new ShardId(RouteIncarnation.random(), 2);
        final ShardId positionShard = new ShardId(RouteIncarnation.random(), 2);
        final SystemMutation mutation = timeFence(mutationShard);
        assertThrows(
                IllegalArgumentException.class,
                () -> new SourceReplayMutation(mutation, kafkaPosition(positionShard), null, null));
    }

    @Test
    void legacyPrefixRetainsTheExactDecodedDeliveryUntilReleaseWithoutChargingTwice() throws Exception {
        final var shard = new ShardId(RouteIncarnation.random(), 0);
        final var start = kafkaPosition(shard);
        final var at = new KafkaSourcePosition(shard, "cluster", start.nativeTopicUuid(), 1, null, 1_001);
        final var assignment = new SourceAssignment(
                shard,
                Bytes.sha256(Bytes.utf8("prefix")),
                1,
                new KafkaActivationBarrier(shard, "cluster", at.nativeTopicUuid(), 2));
        final var mutation = timeFence(shard);
        final long bytes = at.canonicalBytes().length + mutation.encodeFrame().length;
        final var budget = new BoundedReadBudget(2, 2 * bytes, 1_000, () -> 0);

        // Each independent cursor owns one entry. Its first release leaves the same native loan pending.
        class Reader implements TargetWorkerRecoverySource {
            final SourceReplayEntry entry = new SourceReplayMutation(mutation, at, null, null);
            final SourceReplayCursor<SourceReplayEntry> cursor = SourceReplayCursor.guarded(
                    List.of(entry).iterator(),
                    () -> assignment.activationBarrier().validatePosition(at),
                    this);
            int releases;

            public SourceReplayCursor<SourceReplayEntry> replayCursor() {
                return cursor;
            }

            public void requireReaderEntry(SourceReplayEntry original, SourceAssignment expected, SourcePosition cut) {
                assertSame(entry, original);
                assertSame(assignment, expected);
                assertSame(start, cut);
                assertEquals(0, releases, "an exiting loan cannot authorize another read");
            }

            public void releaseDecoded(SourceReplayEntry actual) {
                assertSame(entry, actual);
                if (++releases == 1) {
                    throw new TargetWorkerSourceStartup.FrameCapacityUnavailable("pending decode release");
                }
                assertEquals(2, releases);
            }

            public void requireStartup(
                    SourceAssignment expected,
                    long maximumFrameBytes,
                    WorkClassExecutionRegistry classes,
                    SharedRocksDbResources resources) {
                throw new AssertionError();
            }

            public SourceReplaySuccessor successorAfter(SourcePosition position) {
                assertSame(start, position);
                return SourceReplaySuccessor.strictKafka();
            }

            public TargetOwnedBackendGroup backend() {
                throw new AssertionError();
            }

            public boolean cleanupComplete() {
                throw new AssertionError();
            }

            public void close() {
                throw new AssertionError();
            }
        }
        final var first = new Reader();
        final var capture = new TargetPayloadSummaryLegacyPrefix.PrefixDelivery(first, start, budget);
        final var successor = first.successorAfter(start);
        capture.captureOne(assignment, successor);
        assertSame(start, capture.delivered());
        assertSame(first.entry, first.cursor.peek());
        assertEquals(bytes, budget.chargedBytes());
        capture.captureOne(assignment, successor);
        assertSame(at, capture.delivered());
        assertFalse(first.cursor.hasNext());
        assertEquals(1, budget.actualRecords());

        final var second = new Reader();
        final var replay = new TargetPayloadSummaryLegacyPrefix.PrefixDelivery(second, start, budget);
        final var seen = replay.peek(assignment, null);
        assertSame(second.entry, seen);
        assertThrows(IllegalStateException.class, () -> replay.releaseDecoded(first.entry));
        assertEquals(0, second.releases);
        assertThrows(TargetWorkerSourceStartup.FrameCapacityUnavailable.class, () -> replay.releaseDecoded(seen));
        assertSame(start, replay.delivered());
        assertSame(seen, replay.peek(assignment, null));
        replay.releaseDecoded(seen);
        assertSame(at, replay.delivered());
        assertFalse(second.cursor.hasNext());
        assertEquals(2, budget.actualRecords());
        assertEquals(2 * bytes, budget.chargedBytes());
    }

    private static KafkaSourcePosition kafkaPosition(final ShardId shard) {
        return new KafkaSourcePosition(shard, "cluster", UUID.randomUUID(), 0, null, 1_000);
    }

    private static SystemMutation timeFence(final ShardId shard) throws Exception {
        final TrustedUtcIntervalEvidence proof = new TrustedUtcIntervalEvidence(
                2_000,
                2_000,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("replay-entry-clock"),
                1,
                1,
                1,
                Bytes.sha256(Bytes.utf8("replay-entry-proof")),
                0,
                null);
        final byte[] proofId = Bytes.sha256(Bytes.utf8("replay-entry-proof-id"));
        final byte[] body = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, new ShardSubject(shard).canonicalBytes());
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.TIME_FENCE.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.int64(output, 10, 2_000);
            CanonicalProtobuf.uint32(output, 11, 1);
            CanonicalProtobuf.bytes(output, 12, proofId);
            CanonicalProtobuf.bytes(output, 13, proof.canonicalBytes());
        });
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        return SystemMutation.signed(
                shard,
                SystemMutationType.TIME_FENCE,
                9_000,
                proofId,
                body,
                AuthorIdentity.fence(Bytes.utf8("replay-entry-fence"), 1).canonicalBytes(),
                1,
                keyPair.getPrivate());
    }
}
