package com.nereusstream.delay.runtime;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import com.nereusstream.delay.protocol.AdapterKind;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CommandId;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlRole;
import com.nereusstream.delay.protocol.ControlRoleSet;
import com.nereusstream.delay.protocol.DelayMessageId;
import com.nereusstream.delay.protocol.KafkaBrokerResourceIdentity;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.MessagePrecondition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.ScheduleCommandBody;
import com.nereusstream.delay.protocol.SelfRoutingId;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetHeadRef;
import com.nereusstream.delay.protocol.TargetQueueState;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Opt-in measurement of two production read paths on a disposable format-2 Store. */
public final class TargetStoreHeadMeasurement {
    private static final TargetKeyCodec.Domain DOMAIN = new TargetKeyCodec.Domain(0, 1);

    private TargetStoreHeadMeasurement() {}

    public static void run(final String[] requestedSizes) throws Exception {
        final int[] sizes =
                Arrays.stream(requestedSizes).mapToInt(Integer::parseInt).toArray();
        int previous = 1;
        for (int size : sizes) {
            if (size <= previous || size > 100_000) {
                throw new IllegalArgumentException("backlog sizes must increase within [2, 100000]");
            }
            previous = size;
        }
        if (sizes.length == 0) {
            throw new IllegalArgumentException("provide at least one explicit Store backlog size");
        }
        final Path directory = Files.createTempDirectory("target-store-head-");
        try {
            measure(directory, sizes);
        } finally {
            try (var paths = Files.walk(directory)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(path);
                }
            }
        }
    }

    private static void measure(final Path directory, final int[] sizes) throws Exception {
        final var fixture = new TargetProtocolStoreTestFixture();
        final var physical = new CanonicalTargetPartition(
                BrokerResourceIdentity.kafka(new KafkaBrokerResourceIdentity("head-measurement", new UUID(1, 2))), 0);
        final var profiles = TargetBaselinePublicationFixture.queueProfiles(physical, fixture.scope.shard(), null);
        final var config = ShardStoreConfig.defaults(directory);
        final long at = fixture.origin.brokerLogAppendTimeEpochMs() + 2;
        final var sequence = new LocalSource(fixture.origin, at);
        final var actor = new ControlAuthorizationContext(
                fixture.actor.actorIdHash(),
                ControlRoleSet.of(ControlRole.TENANT_POLICY_ADMINISTRATOR, ControlRole.PLATFORM_OPERATOR),
                fixture.actor.tenantResourceScopeHash());
        try (var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var store = ShardStore.createTarget(config, fixture.scope.shard(), resources)) {
            final var backend = fixture.bootstrap(store, new TargetStoreBackend.WriteLimits(128, 4 << 20))
                    .backend();
            final var queue = TargetBaselinePublicationFixture.createQueue(
                    fixture,
                    backend,
                    store,
                    actor,
                    physical,
                    profiles.dispatch(),
                    profiles.controls(),
                    profiles.destination(),
                    profiles.capability(),
                    sequence,
                    fixture.earlier,
                    at,
                    1_000,
                    100,
                    2_000,
                    null);
            final var intent =
                    ScheduleCommandBody.decode(queue.command().canonicalBody()).intent();
            final var commands = new TargetCommandStore(backend, fixture.scope, fixture.lineage, 16, 1);
            final var rows = new ArrayList<DelayMessageId>();
            rows.add(queue.command().delayMessageId());
            int removed = 0;
            System.out.printf(
                    "# format-2 RocksDB; 1 Shard, 1 Target, 1 ordinary domain; inline_payload_bytes=%d%n",
                    intent.inlinePayload().length);
            System.out.println("# fixture Source positions and authority; "
                    + "setup and assertions excluded from measured read budgets");
            System.out.println("backlog,operation,read_records,read_bytes,denied_reads,exhaustion,"
                    + "native_write_calls,successful_write_calls");
            for (int size : sizes) {
                System.out.printf("# filling to N=%d%n", size);
                while (rows.size() - removed < size) {
                    final long ordinal = rows.size();
                    final var schedule = PreparedCommand.schedule(
                            fixture.scope.shard(),
                            uuid(at, 2 * ordinal + 3),
                            uuid(at, 2 * ordinal + 4),
                            intent,
                            queue.command().retryUntilEpochMs());
                    final var prepared = commands.prepareFirst(
                            budget(),
                            schedule,
                            sequence.next(),
                            queue.commandPolicy(),
                            (reader, binding, pos) -> false,
                            (reader, binding) -> Optional.empty(),
                            queue.schedules(),
                            (binding, pos) -> {
                                throw new AssertionError("inline fixture cannot resolve an object payload");
                            });
                    final var result = commands.commit(prepared, (metadata, scope, source) -> guard());
                    assertEquals(
                            StableCode.SCHEDULED,
                            result.stableCode(),
                            () -> "could not add backlog row " + ordinal + " for N=" + size);
                    rows.add(schedule.delayMessageId());
                }
                assertEquals(size, countOrdinary(store, physical, size));
                final var before = readQueue(store, physical);
                final var oldHead = before.domains().getFirst().ordinaryHead();
                requireHead(oldHead, physical, rows.get(removed), intent.deliverAtEpochMs());
                final var position = sequence.next();
                final var cancel = PreparedCommand.cancel(
                        fixture.scope.shard(),
                        new CommandId(
                                SelfRoutingId.fromLogicalUuid(fixture.scope.shard(), uuid(at, 1_000_000L + removed))
                                        .bytes()),
                        oldHead.messageId(),
                        new MessagePrecondition(null, null),
                        queue.command().retryUntilEpochMs());

                final BoundedReadBudget cancelBudget = budget();
                final var beforeCancel = store.operationStatistics();
                final var prepared = commands.prepareFirst(
                        cancelBudget,
                        cancel,
                        position,
                        queue.commandPolicy(),
                        (reader, binding, pos) -> false,
                        (reader, binding) -> Optional.empty(),
                        queue.schedules(),
                        (binding, pos) -> {
                            throw new AssertionError("cancel does not resolve an object payload");
                        });
                assertEquals(
                        beforeCancel.nativeWriteCalls(),
                        store.operationStatistics().nativeWriteCalls());
                final CommandResult canceled = commands.commit(prepared, (metadata, scope, source) -> guard());
                final var afterCancel = store.operationStatistics();
                assertEquals(StableCode.CANCELED, canceled.stableCode());

                assertEquals(position, store.appliedShardLogPosition());
                requireFirstAndPosition(store, cancel, position, canceled);
                assertNull(store.get(ColumnFamily.TIMELINE, oldHead.key()));
                final var updated = readQueue(store, physical);
                assertEquals(TargetQueueState.nextRevision(before.headRevision()), updated.headRevision());
                final var next = updated.domains().getFirst().ordinaryHead();
                requireHead(next, physical, rows.get(++removed), intent.deliverAtEpochMs());

                final BoundedReadBudget probeBudget = budget();
                final var beforeProbe = store.operationStatistics();
                final var probe = new TargetHeadCostProbe(backend, fixture.scope, 1)
                        .probe(probeBudget, next, (metadata, scope) -> guard());
                final var afterProbe = store.operationStatistics();
                assertEquals(next, probe.head());
                assertEquals(updated, probe.queue());
                assertEquals(intent.deliverAtEpochMs(), probe.deliverAtEpochMs());
                final int payload = intent.inlinePayload().length;
                final int metadata = intent.adapterMetadata().canonicalBytes().length;
                assertEquals(
                        probe.accounting().accountedPublishBytes(AdapterKind.KAFKA, payload, metadata),
                        probe.executionBytes());
                assertEquals(
                        probe.accounting().schedulingCost(AdapterKind.KAFKA, payload, metadata),
                        probe.schedulingCost());
                assertEquals(size - 1, countOrdinary(store, physical, size));
                report(size, "cancel_prepare_and_commit_writes", cancelBudget, beforeCancel, afterCancel, 1);
                report(size, "next_head_cost_probe", probeBudget, beforeProbe, afterProbe, 0);
                System.out.flush();
            }
        }
    }

    private static TargetQueueState readQueue(final ShardStore store, final CanonicalTargetPartition physical) {
        final var value = store.get(ColumnFamily.META, TargetKeyCodec.state(physical.id()));
        return TargetQueueState.decode(
                TargetValueEnvelope.decode(value, TargetQueueState.VALUE_TYPE).payload());
    }

    private static void requireHead(
            final TargetHeadRef head,
            final CanonicalTargetPartition physical,
            final DelayMessageId expected,
            final long deliverAtEpochMs) {
        assertEquals(expected, head.messageId());
        assertEquals(physical.id(), head.target());
        assertEquals(DOMAIN, head.domain());
        assertEquals(0, head.generation());
        assertEquals(deliverAtEpochMs, head.timeEpochMs());
        assertFalse(head.nativeCandidate());
    }

    private static int countOrdinary(final ShardStore store, final CanonicalTargetPartition physical, final int n) {
        final byte[] lower = TargetKeyCodec.candidatePrefix(TargetKeyCodec.CandidateKind.DUE, physical.id(), DOMAIN);
        final byte[] upper = lower.clone();
        upper[upper.length - 1]++;
        final var visited = store.visitResult(
                ColumnFamily.TIMELINE,
                lower,
                upper,
                n + 1,
                new BoundedReadBudget(n + 2, 1L << 30, TimeUnit.MINUTES.toNanos(2), System::nanoTime),
                (row, budget) -> true);
        assertEquals(ShardStore.VisitStop.RANGE_END, visited.stop());
        return visited.visited();
    }

    private static void requireFirstAndPosition(
            final ShardStore store,
            final PreparedCommand cancel,
            final KafkaSourcePosition at,
            final CommandResult canceled) {
        final var first = readResult(
                store, TargetKeyCodec.RESULT_COMMAND_TAG, cancel.commandId().bytes());
        final var position = readResult(store, TargetKeyCodec.RESULT_POSITION_TAG, at.canonicalBytes());
        position.requireFirst(first);
        final var persisted = CommandDedupeRecord.decode(first.typedPayload());
        assertArrayEquals(cancel.commandHash(), persisted.commandHash());
        assertArrayEquals(canceled.encode(), persisted.result().encode());
        assertArrayEquals(at.canonicalBytes(), persisted.result().appliedSourcePosition());
    }

    private static TargetResultRecord readResult(final ShardStore store, final int tag, final byte[] suffix) {
        final byte[] key = Bytes.concat(new byte[] {(byte) tag, TargetKeyCodec.KEY_FORMAT}, suffix);
        return TargetResultRecord.decode(
                TargetValueEnvelope.decode(store.get(ColumnFamily.DEDUPE, key), TargetResultRecord.VALUE_TYPE)
                        .payload());
    }

    private static void report(
            final int n,
            final String phase,
            final BoundedReadBudget budget,
            final ShardStore.OperationStatistics before,
            final ShardStore.OperationStatistics after,
            final long writeCalls) {
        final long nativeWrites = after.nativeWriteCalls() - before.nativeWriteCalls();
        final long successfulWrites = after.successfulWriteCalls() - before.successfulWriteCalls();
        assertEquals(writeCalls, nativeWrites);
        assertEquals(writeCalls, successfulWrites);
        assertEquals(0, budget.deniedReads());
        assertNull(budget.exhaustion());
        System.out.printf(
                "%d,%s,%d,%d,%d,%s,%d,%d%n",
                n,
                phase,
                budget.actualRecords(),
                budget.actualBytes(),
                budget.deniedReads(),
                budget.exhaustion(),
                nativeWrites,
                successfulWrites);
    }

    private static BoundedReadBudget budget() {
        return new BoundedReadBudget(16_384, 64L << 20, TimeUnit.SECONDS.toNanos(30), System::nanoTime);
    }

    private static TargetStoreBackend.CommitGuard guard() {
        return TargetProtocolStoreTestFixture.guard();
    }

    private static UUID uuid(final long time, final long tie) {
        return new UUID((time << 16) | 0x7000L, 0x8000000000000000L | tie);
    }

    private static final class LocalSource implements TargetBaselinePublicationFixture.Source {
        private final KafkaSourcePosition original;
        private final long time;
        private long offset;

        private LocalSource(final KafkaSourcePosition original, final long time) {
            this.original = original;
            this.time = time;
            offset = original.offset();
        }

        private KafkaSourcePosition next() {
            return TargetProtocolStoreTestFixture.source(original, offset++, time);
        }

        @Override
        public KafkaSourcePosition append(final SystemMutation mutation) {
            return next();
        }

        @Override
        public KafkaSourcePosition append(final PreparedCommand command) {
            return next();
        }
    }
}
