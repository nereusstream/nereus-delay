package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.guard;
import static com.nereusstream.delay.runtime.TargetStoreHeadMeasurement.budget;
import static com.nereusstream.delay.runtime.TargetStoreHeadMeasurement.countOrdinary;
import static com.nereusstream.delay.runtime.TargetStoreHeadMeasurement.readQueue;
import static com.nereusstream.delay.runtime.TargetStoreHeadMeasurement.requireFirstAndPosition;
import static com.nereusstream.delay.runtime.TargetStoreHeadMeasurement.requireHead;
import static com.nereusstream.delay.runtime.TargetStoreHeadMeasurement.uuid;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.CommandId;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlRole;
import com.nereusstream.delay.protocol.ControlRoleSet;
import com.nereusstream.delay.protocol.DelayMessageId;
import com.nereusstream.delay.protocol.KafkaBrokerResourceIdentity;
import com.nereusstream.delay.protocol.MessagePrecondition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.ScheduleCommandBody;
import com.nereusstream.delay.protocol.SelfRoutingId;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.TargetQueueState;
import com.nereusstream.delay.protocol.TargetQuotaAggregate;
import com.nereusstream.delay.protocol.TargetQuotaCounter;
import com.nereusstream.delay.protocol.TargetQuotaIdentity;
import com.nereusstream.delay.protocol.TargetQuotaTotal;
import com.nereusstream.delay.protocol.TargetQuotaUsage;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Opt-in fixed-total-backlog measurement of one Target's quota mutation as occupied Targets increase. */
public final class TargetStoreQuotaMeasurement {
    private static final int BACKLOG = 128;
    private static final int MEASURED_BACKLOG = 16;
    private static final int MAX_TARGETS = 16;

    private TargetStoreQuotaMeasurement() {}

    public static void run() throws Exception {
        final Path directory = Files.createTempDirectory("target-store-quota-");
        try {
            System.out.println("# format-2 RocksDB; fixed N=128, measured Target depth=16; 4 B inline");
            System.out.println(
                    "targets,total_backlog,measured_depth,other_counter_pairs_unchanged,other_totals_unchanged,"
                            + "prepare_read_records,prepare_read_bytes,denied_reads,exhaustion,"
                            + "native_writes,successful_writes");
            for (int l : new int[] {2, 8, MAX_TARGETS}) {
                measure(directory.resolve("targets-" + l), l);
            }
        } finally {
            try (var paths = Files.walk(directory)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(path);
                }
            }
        }
    }

    private static void measure(final Path path, final int targetCount) throws Exception {
        final var fixture = new TargetProtocolStoreTestFixture();
        final long time = fixture.origin.brokerLogAppendTimeEpochMs() + 2;
        final var source = new TargetStoreHeadMeasurement.LocalSource(fixture.origin, time);
        final var actor = new ControlAuthorizationContext(
                fixture.actor.actorIdHash(),
                ControlRoleSet.of(ControlRole.TENANT_POLICY_ADMINISTRATOR, ControlRole.PLATFORM_OPERATOR),
                fixture.actor.tenantResourceScopeHash());
        final var config = ShardStoreConfig.defaults(path);
        try (var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var store = ShardStore.createTarget(config, fixture.scope.shard(), resources)) {
            final var backend = fixture.bootstrap(store, new TargetStoreBackend.WriteLimits(128, 4 << 20))
                    .backend();
            final var commands = new TargetCommandStore(backend, fixture.scope, fixture.lineage, 16, 1);
            final var targets = new ArrayList<ActiveTarget>();
            final var parent = fixture.rootRequest.next().limit();
            final var child = childLimit(parent);
            var allocated = TargetQuotaUsage.empty();
            for (int i = 0; i < targetCount; i++) {
                allocated = allocated.add(child);
                assertTrue(parent.permitsGrowth(TargetQuotaUsage.empty(), allocated));
                final int remainder = BACKLOG - MEASURED_BACKLOG;
                final int depth = i == 0
                        ? MEASURED_BACKLOG
                        : remainder / (targetCount - 1) + (i <= remainder % (targetCount - 1) ? 1 : 0);
                targets.add(fill(fixture, backend, store, commands, source, actor, child, i, depth, time));
            }
            assertEquals(
                    BACKLOG,
                    targets.stream()
                            .mapToInt(target -> countOrdinary(store, target.physical(), target.depth()))
                            .sum());
            final Snapshot before = snapshot(backend, fixture, targets);
            requireActiveTotal(before, BACKLOG);
            for (int i = 0; i < targetCount; i++) {
                assertEquals(
                        targets.get(i).depth(),
                        active(before.targets().get(i).total().usage()));
            }
            final var selected = targets.getFirst();
            final var queueBefore = readQueue(store, selected.physical());
            final var oldHead = queueBefore.domains().getFirst().ordinaryHead();
            requireHead(
                    oldHead, selected.physical(), selected.queue().command().delayMessageId(), selected.deliverAt());
            final var cancel = PreparedCommand.cancel(
                    fixture.scope.shard(),
                    new CommandId(SelfRoutingId.fromLogicalUuid(fixture.scope.shard(), uuid(time, 1_000_000L))
                            .bytes()),
                    oldHead.messageId(),
                    new MessagePrecondition(null, null),
                    selected.queue().command().retryUntilEpochMs());

            final var at = source.next();
            final var measured = budget();
            final var beforeWrite = store.operationStatistics();
            final var prepared = commands.prepareFirst(
                    measured,
                    cancel,
                    at,
                    selected.queue().commandPolicy(),
                    (reader, binding, pos) -> false,
                    (reader, binding) -> Optional.empty(),
                    selected.queue().schedules(),
                    (binding, pos) -> {
                        throw new AssertionError("cancel cannot resolve an object payload");
                    });
            assertEquals(
                    beforeWrite.nativeWriteCalls(), store.operationStatistics().nativeWriteCalls());
            final var result = commands.commit(prepared, (metadata, scope, position) -> guard());
            final var afterWrite = store.operationStatistics();
            assertEquals(1, afterWrite.nativeWriteCalls() - beforeWrite.nativeWriteCalls());
            assertEquals(1, afterWrite.successfulWriteCalls() - beforeWrite.successfulWriteCalls());
            assertEquals(0, measured.deniedReads());
            assertNull(measured.exhaustion());

            assertEquals(StableCode.CANCELED, result.stableCode());
            assertEquals(at, store.appliedShardLogPosition());
            requireFirstAndPosition(store, cancel, at, result);
            assertNull(store.get(ColumnFamily.TIMELINE, oldHead.key()));
            final var queueAfter = readQueue(store, selected.physical());
            assertEquals(TargetQueueState.nextRevision(queueBefore.headRevision()), queueAfter.headRevision());
            requireHead(
                    queueAfter.domains().getFirst().ordinaryHead(),
                    selected.physical(),
                    selected.second(),
                    selected.deliverAt());
            assertEquals(MEASURED_BACKLOG - 1, countOrdinary(store, selected.physical(), selected.depth()));

            final var after = snapshot(backend, fixture, targets);
            requireActiveTotal(after, BACKLOG - 1);
            assertEquals(before.aggregate().revision() + 1, after.aggregate().revision());
            assertEquals(at, after.aggregate().mutation().source());
            final var oldLocal = before.targets().getFirst();
            final var newLocal = after.targets().getFirst();
            assertEquals(MEASURED_BACKLOG - 1, active(newLocal.total().usage()));
            assertEquals(oldLocal.total().revision() + 1, newLocal.total().revision());
            assertEquals(oldLocal.primary().revision() + 1, newLocal.primary().revision());
            assertEquals(oldLocal.mirror().revision() + 1, newLocal.mirror().revision());
            assertEquals(at, newLocal.total().mutation().source());
            assertEquals(at, newLocal.primary().mutation().source());
            assertEquals(at, newLocal.mirror().mutation().source());
            for (int i = 1; i < targetCount; i++) {
                final var oldQuota = before.targets().get(i);
                final var newQuota = after.targets().get(i);
                assertArrayEquals(
                        oldQuota.primary().canonicalBytes(), newQuota.primary().canonicalBytes());
                assertArrayEquals(
                        oldQuota.mirror().canonicalBytes(), newQuota.mirror().canonicalBytes());
                assertArrayEquals(
                        oldQuota.total().canonicalBytes(), newQuota.total().canonicalBytes());
                final var other = targets.get(i);
                assertEquals(other.depth(), countOrdinary(store, other.physical(), other.depth()));
            }
            System.out.printf(
                    "%d,%d,%d,%d,%d,%d,%d,%d,%s,%d,%d%n",
                    targetCount,
                    BACKLOG,
                    MEASURED_BACKLOG,
                    targetCount - 1,
                    targetCount - 1,
                    measured.actualRecords(),
                    measured.actualBytes(),
                    measured.deniedReads(),
                    measured.exhaustion(),
                    afterWrite.nativeWriteCalls() - beforeWrite.nativeWriteCalls(),
                    afterWrite.successfulWriteCalls() - beforeWrite.successfulWriteCalls());
        }
    }

    private static TargetQuotaUsage childLimit(final TargetQuotaUsage parent) {
        final long[] amounts = parent.resources().amounts();
        for (CapacityDimension dimension : CapacityDimension.values()) {
            final int index = dimension.wireValue() - 1;
            amounts[index] = index < 15 ? amounts[index] / (2L * MAX_TARGETS) : 0;
        }
        return new TargetQuotaUsage(new CapacityVector(amounts), 1, 1, 0, 1);
    }

    private static ActiveTarget fill(
            final TargetProtocolStoreTestFixture fixture,
            final TargetStoreBackend backend,
            final ShardStore store,
            final TargetCommandStore commands,
            final TargetStoreHeadMeasurement.LocalSource source,
            final ControlAuthorizationContext actor,
            final TargetQuotaUsage child,
            final int index,
            final int depth,
            final long time)
            throws Exception {
        final var physical = new CanonicalTargetPartition(
                BrokerResourceIdentity.kafka(
                        new KafkaBrokerResourceIdentity("quota-measurement", new UUID(1, index + 1))),
                0);
        final var profiles = TargetBaselinePublicationFixture.queueProfiles(
                physical, fixture.scope.shard(), null, "member-" + index);
        final long suffix = 1 + 2_000L * index;
        final var seed = new TargetBaselinePublicationFixture.QueueSeed(
                child, id("grant", physical), id("grant-operation", physical), id("membership", physical), suffix);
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
                source,
                fixture.earlier,
                time,
                1_000,
                100,
                2_000,
                null,
                seed);
        final var intent =
                ScheduleCommandBody.decode(queue.command().canonicalBody()).intent();
        final var second = PreparedCommand.schedule(
                        fixture.scope.shard(),
                        uuid(time, suffix + 2),
                        uuid(time, suffix + 3),
                        intent,
                        queue.command().retryUntilEpochMs())
                .delayMessageId();
        for (int i = 1; i < depth; i++) {
            final var command = PreparedCommand.schedule(
                    fixture.scope.shard(),
                    uuid(time, suffix + 2L * i),
                    uuid(time, suffix + 2L * i + 1),
                    intent,
                    queue.command().retryUntilEpochMs());
            final var prepared = commands.prepareFirst(
                    budget(),
                    command,
                    source.next(),
                    queue.commandPolicy(),
                    (reader, binding, pos) -> false,
                    (reader, binding) -> Optional.empty(),
                    queue.schedules(),
                    (binding, pos) -> {
                        throw new AssertionError("inline fixture cannot resolve an object payload");
                    });
            assertEquals(
                    StableCode.SCHEDULED,
                    commands.commit(prepared, (metadata, scope, position) -> guard())
                            .stableCode());
        }
        return new ActiveTarget(physical, queue, depth, intent.deliverAtEpochMs(), second);
    }

    private static byte[] id(final String label, final CanonicalTargetPartition physical) {
        return Bytes.sha256(Bytes.utf8(label), physical.id().bytes());
    }

    private static Snapshot snapshot(
            final TargetStoreBackend backend,
            final TargetProtocolStoreTestFixture fixture,
            final List<ActiveTarget> targets) {
        return backend.guardedRead(
                budget(),
                reader -> {
                    final var aggregate = reader.aggregate();
                    final var quotas = new ArrayList<Quota>();
                    for (var target : targets) {
                        final var physical = target.physical().id();
                        final var allocation = target.queue().allocation();
                        final var primary = reader.counter(new TargetQuotaIdentity(
                                TargetQuotaIdentity.Kind.TARGET, fixture.scope.shard(), allocation, physical, null));
                        final var mirror = reader.counter(new TargetQuotaIdentity(
                                TargetQuotaIdentity.Kind.TENANT_TARGET,
                                fixture.scope.shard(),
                                allocation,
                                physical,
                                fixture.scope.tenantScope()));
                        final var total = reader.total(fixture.scope.forTarget(physical));
                        total.requireCounter(primary);
                        total.requireAggregate(aggregate);
                        assertEquals(primary.usage(), total.usage());
                        assertEquals(primary.usage().resources(), mirror.usage().resources());
                        quotas.add(new Quota(primary, mirror, total));
                    }
                    return new Snapshot(aggregate, List.copyOf(quotas));
                },
                (metadata, scope) -> guard());
    }

    private static void requireActiveTotal(final Snapshot snapshot, final int expected) {
        assertEquals(snapshot.targets().size(), snapshot.aggregate().usage().targets());
        assertEquals(expected, active(snapshot.aggregate().usage()));
        assertEquals(
                expected,
                snapshot.targets().stream()
                        .mapToLong(q -> active(q.total().usage()))
                        .sum());
    }

    private static long active(final TargetQuotaUsage usage) {
        return usage.resources().amount(CapacityDimension.ACTIVE_MESSAGES);
    }

    private record ActiveTarget(
            CanonicalTargetPartition physical,
            TargetBaselinePublicationFixture.Queue queue,
            int depth,
            long deliverAt,
            DelayMessageId second) {}

    private record Quota(TargetQuotaCounter primary, TargetQuotaCounter mirror, TargetQuotaTotal total) {}

    private record Snapshot(TargetQuotaAggregate aggregate, List<Quota> targets) {}
}
