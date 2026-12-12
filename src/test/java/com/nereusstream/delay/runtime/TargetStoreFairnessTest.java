package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.protocol.CapacityDimension.ACTIVE_MESSAGES;
import static com.nereusstream.delay.protocol.CapacityDimension.INFLIGHT_BYTES;
import static com.nereusstream.delay.protocol.CapacityDimension.INFLIGHT_MESSAGES;
import static com.nereusstream.delay.protocol.CapacityDimension.PENDING_PAYLOAD_BYTES;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.guard;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.TargetWorkerOrdinaryDrr;
import com.nereusstream.delay.ownership.TargetWorkerOrdinaryDrrTestBridge;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlRole;
import com.nereusstream.delay.protocol.ControlRoleSet;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetQuotaAggregate;
import com.nereusstream.delay.protocol.TargetQuotaScope;
import com.nereusstream.delay.protocol.TargetQuotaTotal;
import com.nereusstream.delay.protocol.TargetQuotaUsage;
import com.nereusstream.delay.scheduler.SchedulerBudget;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ReadIncompleteException;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TargetStoreFairnessTest {
    @TempDir
    Path root;

    @Test
    void registeredTargetWakesBeforeAndAfterFirstScheduleOnSecondShard() throws Exception {
        final var x = new TargetProtocolStoreTestFixture(400, 500, 1);
        final var y = new TargetProtocolStoreTestFixture(400, 500, 2);
        final var physical = CanonicalTargetPartition.decode(
                TargetBaselinePublicationFixture.vector("target-compatibility", "kafka.target"));
        final var id = physical.id();
        final var config = ShardStoreConfig.defaults(root);
        final var writes = new TargetStoreBackend.WriteLimits(128, 4 << 20);
        final TargetStoreBackend.ReadAuthority reads = (metadata, scope) -> guard();
        try (var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var first = ShardStore.createTarget(config, x.scope.shard(), resources);
                var second = ShardStore.createTarget(config, y.scope.shard(), resources)) {
            final var left = x.bootstrap(first, writes).backend();
            final var right = y.bootstrap(second, writes).backend();
            final var signal = new TargetStoreBackend.TargetQueueChangeSignal();
            signal.configureTargetLimit(1);
            left.bindTargetQueueChangeSignal(signal);
            right.bindTargetQueueChangeSignal(signal);
            final var cache = new TargetQueueHeadCache();
            cache.configure(1);
            right.bindTargetQueueHeadCache(cache);
            final var xQueues = new TargetQueueSnapshotReader(left, 1);
            final var yQueues = new TargetQueueSnapshotReader(right, 1, cache);
            final var readers = Map.of(x.scope.shard(), xQueues, y.scope.shard(), yQueues);
            final var scheduled = register(x, left, first, physical, () -> {});
            final var initialSnapshot = TargetWorkerOrdinaryDrrTestBridge.sharedSnapshot(
                    readers, reads, TargetProtocolStoreTestFixture::budget);
            final var initial = initialSnapshot.targets().getFirst();
            assertEquals(physical, initial.physical());
            assertEquals(1, initial.sources().size());
            assertEquals(x.scope.shard(), initial.sources().getFirst().shard());
            signal.registerTargets(List.of(initial.id()));
            assertTrue(signal.drainChanges().inventoryDirty());
            final var empty = budget();
            assertTrue(yQueues.readTarget(empty, id, reads).isEmpty());
            assertEquals(2, empty.actualRecords());
            assertTrue(cache.lookup(id, 1).hit());
            final long unchanged = first.latestSequenceNumber();
            final var xHead = initial.sources()
                    .getFirst()
                    .entry()
                    .queue()
                    .domains()
                    .getFirst()
                    .ordinaryHead();
            final var probes = Map.of(
                    x.scope.shard(),
                    new TargetHeadCostProbe(left, x.scope, 1),
                    y.scope.shard(),
                    new TargetHeadCostProbe(right, y.scope, 1));
            final long cost =
                    probes.get(x.scope.shard()).probe(budget(), xHead, reads).schedulingCost();
            final long quantum = cost / 2 + cost % 2;
            final long elapsed = TimeUnit.SECONDS.toNanos(30);
            final var source = first.appliedShardLogPosition();
            final var quota = accounting(left, x.scope.forTarget(id), reads);
            final var owner = new OwnerIdentity(bytes(16, 0xd1), bytes(16, 0xd2), 1, bytes(32, 0xd3));
            final var claims = new TargetClaimStore(left, x.scope, x.lineage, 1, (kind, delta) -> {
                assertEquals(TargetQuotaDelta.LocalClaimKind.CLAIM, kind);
                assertEquals(source, delta.mutation().source());
            });
            final long now = xHead.timeEpochMs();
            final var turns = TargetWorkerOrdinaryDrrTestBridge.openTurns(
                    initialSnapshot,
                    readers,
                    probes,
                    reads,
                    TargetProtocolStoreTestFixture::budget,
                    now,
                    new TargetWorkerOrdinaryDrr.Limits(quantum, cost, cost, 1, 4096, 32L << 20, elapsed),
                    new SchedulerBudget(1, cost, elapsed),
                    selected -> Optional.of(() -> {
                        assertEquals(xHead, selected.head());
                        final var prepared = claims.prepareClaim(
                                budget(),
                                selected.head(),
                                owner,
                                now,
                                now + 1_000,
                                selected.executionBytes(),
                                bytes(32, 0x95));
                        claims.commit(prepared, (metadata, scope, position) -> guard());
                        return prepared.claim();
                    }));
            final long beforeWait = second.latestSequenceNumber();
            final var waiting = turns.get();
            assertEquals(TargetWorkerOrdinaryDrr.Stop.CREDIT_WAIT, waiting.stop());
            assertEquals(0, waiting.schedulingBytes());
            assertEquals(1, waiting.targetVisits());
            assertEquals(unchanged, first.latestSequenceNumber());
            assertEquals(beforeWait, second.latestSequenceNumber());

            final var bound = register(y, right, second, physical, () -> {
                final var membership = signal.drainChanges();
                assertFalse(membership.inventoryDirty());
                assertEquals(Set.of(id), membership.dirtyTargets());
                assertFalse(cache.lookup(id, 1).hit());
                final var total =
                        accounting(right, y.scope.forTarget(id), reads).total();
                assertEquals(0, total.usage().targets());
                assertEquals(0, total.usage().executionDomains());
                assertFalse(total.usage().resources().isZero());
                assertNull(second.get(ColumnFamily.META, TargetKeyCodec.state(id)));
                final long sequence = second.latestSequenceNumber();
                final var current = xQueues.readTarget(budget(), id, reads).orElseThrow();
                assertEquals(xHead, current.queue().domains().getFirst().ordinaryHead());
                assertEquals(scheduled.command().delayMessageId(), xHead.messageId());
                probes.get(x.scope.shard()).probe(budget(), xHead, reads);
                final var shortRead = new BoundedReadBudget(3, 1 << 20, 30_000_000_000L, System::nanoTime);
                final var incomplete =
                        assertThrows(ReadIncompleteException.class, () -> yQueues.readTarget(shortRead, id, reads));
                assertEquals(BoundedReadBudget.Exhaustion.RECORDS, incomplete.reason());
                assertEquals(3, shortRead.actualRecords());
                assertFalse(cache.lookup(id, 1).hit());
                final var before = new BoundedReadBudget(4, 1 << 20, 30_000_000_000L, System::nanoTime);
                assertTrue(yQueues.readTarget(before, id, reads).isEmpty());
                assertEquals(4, before.actualRecords());
                assertTrue(cache.lookup(id, 1).hit());
                final var hit = budget();
                assertTrue(yQueues.readTarget(hit, id, reads).isEmpty());
                assertEquals(0, hit.actualRecords());
                assertEquals(sequence, second.latestSequenceNumber());
            });

            final var change = signal.drainChanges();
            assertFalse(change.inventoryDirty());
            assertEquals(Set.of(id), change.dirtyTargets());
            assertFalse(cache.lookup(id, 1).hit());
            final var cold = budget();
            final var entry = yQueues.readTarget(cold, id, reads).orElseThrow();
            assertEquals(2, cold.actualRecords());
            final var head = entry.queue().domains().getFirst().ordinaryHead();
            assertEquals(bound.command().delayMessageId(), head.messageId());
            final var yCost = probes.get(y.scope.shard()).probe(budget(), head, reads);
            assertEquals(now, yCost.deliverAtEpochMs());
            assertEquals(cost, yCost.schedulingCost());
            final long boundSequence = second.latestSequenceNumber();
            final var refreshedSnapshot = TargetWorkerOrdinaryDrrTestBridge.sharedSnapshot(
                    readers, reads, TargetProtocolStoreTestFixture::budget);
            final var refreshed = refreshedSnapshot.targets().getFirst();
            assertEquals(initial.physical(), refreshed.physical());
            assertEquals(
                    Set.of(x.scope.shard(), y.scope.shard()),
                    refreshed.sources().stream()
                            .map(member -> member.shard())
                            .collect(java.util.stream.Collectors.toSet()));
            final var hot = budget();
            assertEquals(entry, yQueues.readTarget(hot, id, reads).orElseThrow());
            assertEquals(0, hot.actualRecords());
            assertEquals(unchanged, first.latestSequenceNumber());

            turns.refresh(refreshedSnapshot);
            assertEquals(unchanged, first.latestSequenceNumber());
            assertEquals(boundSequence, second.latestSequenceNumber());
            final var beforeClaim = first.operationStatistics();
            final var served = turns.get();
            assertEquals(1, served.targetVisits());
            assertEquals(cost, served.schedulingBytes());
            assertEquals(1, served.claims().size());
            final var claim = served.claims().getFirst();
            assertEquals(xHead, claim.selected());
            requireWrites(1, beforeClaim, first.operationStatistics());
            assertEquals(source, first.appliedShardLogPosition());
            final var after = accounting(left, x.scope.forTarget(id), reads);
            requireClaimCharge(quota.total().usage(), after.total().usage(), claim.executionBytes());
            assertEquals(boundSequence, second.latestSequenceNumber());
            assertEquals(entry, yQueues.readTarget(budget(), id, reads).orElseThrow());

            // Inject a missing STATE after the legitimate first binding in this disposable Store.
            assertEquals(
                    1,
                    accounting(right, y.scope.forTarget(id), reads)
                            .total()
                            .usage()
                            .targets());
            second.write(batch -> batch.delete(ColumnFamily.META, TargetKeyCodec.state(id)));
            final var uncached = new TargetQueueSnapshotReader(right, 1);
            final var lost = assertThrows(IllegalStateException.class, () -> uncached.readTarget(budget(), id, reads));
            assertEquals("Target quota still charges a missing queue or domain", lost.getMessage());
        }
    }

    private static TargetBaselinePublicationFixture.Queue register(
            TargetProtocolStoreTestFixture fixture,
            TargetStoreBackend backend,
            ShardStore store,
            CanonicalTargetPartition physical,
            Runnable beforeSchedule)
            throws Exception {
        final var actor = new ControlAuthorizationContext(
                fixture.actor.actorIdHash(),
                ControlRoleSet.of(ControlRole.TENANT_POLICY_ADMINISTRATOR, ControlRole.PLATFORM_OPERATOR),
                fixture.actor.tenantResourceScopeHash());
        final var profiles = TargetBaselinePublicationFixture.queueProfiles(physical, fixture.scope.shard(), null);
        final var source = new TargetBaselinePublicationFixture.Source() {
            private long next;

            @Override
            public KafkaSourcePosition append(SystemMutation mutation) {
                return TargetBaselinePublicationFixture.source(fixture, next++);
            }

            @Override
            public KafkaSourcePosition append(PreparedCommand command) {
                beforeSchedule.run();
                return TargetBaselinePublicationFixture.source(fixture, next++);
            }
        };
        return TargetBaselinePublicationFixture.createQueue(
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
                TargetBaselinePublicationFixture.source(fixture, 2).brokerPersistenceTimeEpochMs(),
                1000,
                100,
                2000,
                null);
    }

    @Test
    void creditWaitFeedsNextDurableClaimWithoutWritingFairness() throws Exception {
        final var fixture = new TargetProtocolStoreTestFixture();
        final var physical = CanonicalTargetPartition.decode(
                TargetBaselinePublicationFixture.vector("target-compatibility", "kafka.target"));
        final var profiles = TargetBaselinePublicationFixture.queueProfiles(physical, fixture.scope.shard(), null);
        final var actor = new ControlAuthorizationContext(
                fixture.actor.actorIdHash(),
                ControlRoleSet.of(ControlRole.TENANT_POLICY_ADMINISTRATOR, ControlRole.PLATFORM_OPERATOR),
                fixture.actor.tenantResourceScopeHash());
        final var config = ShardStoreConfig.defaults(root);
        try (var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var store = ShardStore.createTarget(config, fixture.scope.shard(), resources)) {
            final var backend = fixture.bootstrap(store, new TargetStoreBackend.WriteLimits(128, 4 << 20))
                    .backend();
            TargetBaselinePublicationFixture.createQueue(
                    fixture,
                    backend,
                    store,
                    actor,
                    physical,
                    profiles.dispatch(),
                    profiles.controls(),
                    profiles.destination(),
                    profiles.capability());
            final TargetStoreBackend.ReadAuthority readAuthority = (metadata, scope) -> guard();
            final var queues = new TargetQueueSnapshotReader(backend, 1);
            final var entry =
                    queues.readTarget(budget(), physical.id(), readAuthority).orElseThrow();
            final var head = entry.queue().domains().getFirst().ordinaryHead();
            final var costs = new TargetHeadCostProbe(backend, fixture.scope, 1);
            final var expected = costs.probe(budget(), head, readAuthority);
            final long cost = expected.schedulingCost();
            final long quantum = cost / 2 + cost % 2;
            assertTrue(quantum < cost);
            final long elapsed = TimeUnit.SECONDS.toNanos(30);
            final long now = head.timeEpochMs();
            final var source = store.appliedShardLogPosition();
            final long sourceSequence = store.shardMutationSequence();
            final var owner = new OwnerIdentity(bytes(16, 0xd1), bytes(16, 0xd2), 1, bytes(32, 0xd3));
            final var claims = new TargetClaimStore(backend, fixture.scope, fixture.lineage, 1, (kind, delta) -> {
                assertEquals(TargetQuotaDelta.LocalClaimKind.CLAIM, kind);
                assertEquals(source, delta.mutation().source());
            });
            final var turns = TargetWorkerOrdinaryDrrTestBridge.claimTurns(
                    fixture.scope.shard(),
                    queues,
                    costs,
                    readAuthority,
                    TargetProtocolStoreTestFixture::budget,
                    now,
                    new TargetWorkerOrdinaryDrr.Limits(quantum, cost, cost, 1, 4096, 32L << 20, elapsed),
                    new SchedulerBudget(1, cost, elapsed),
                    selected -> {
                        assertEquals(expected, selected);
                        return () -> {
                            final var prepared = claims.prepareClaim(
                                    budget(),
                                    selected.head(),
                                    owner,
                                    now,
                                    now + 1_000,
                                    selected.executionBytes(),
                                    bytes(32, 0x95));
                            claims.commit(prepared, (metadata, scope, position) -> guard());
                            return prepared.claim();
                        };
                    });
            final var targetScope = fixture.scope.forTarget(physical.id());
            final var beforeQuota = accounting(backend, targetScope, readAuthority);
            final long beforeSequence = store.latestSequenceNumber();
            final var before = store.operationStatistics();

            final var credit = turns.get();
            final var afterCredit = store.operationStatistics();
            final long creditSequence = store.latestSequenceNumber();
            assertEquals(TargetWorkerOrdinaryDrr.Stop.CREDIT_WAIT, credit.stop());
            assertEquals(1, credit.targetVisits());
            assertEquals(0, credit.schedulingBytes());
            assertTrue(credit.claims().isEmpty());
            assertEquals(beforeSequence, creditSequence);
            requireWrites(0, before, afterCredit);

            final var accepted = turns.get();
            final var afterClaim = store.operationStatistics();
            assertEquals(TargetWorkerOrdinaryDrr.Stop.NORMAL, accepted.stop());
            assertEquals(1, accepted.targetVisits());
            assertEquals(cost, accepted.schedulingBytes());
            assertEquals(1, accepted.claims().size());
            requireWrites(1, afterCredit, afterClaim);
            assertTrue(store.latestSequenceNumber() > beforeSequence);
            final var claim = accepted.claims().getFirst();
            assertEquals(head, claim.selected());
            assertEquals(owner, claim.owner());
            assertEquals(expected.executionBytes(), claim.executionBytes());
            final var durable = backend.guardedRead(
                    budget(),
                    reader -> {
                        final var message = TargetMessageRecord.decode(TargetValueEnvelope.decode(
                                        reader.get(ColumnFamily.ID, TargetKeyCodec.message(head.messageId())),
                                        TargetMessageRecord.VALUE_TYPE)
                                .payload());
                        assertEquals(
                                CurrentSendWorkKind.CLAIMED, message.runtime().currentWorkKind());
                        assertArrayEquals(claim.claimId(), message.runtime().claimId());
                        return TargetClaimStore.current(reader, message);
                    },
                    readAuthority);
            assertArrayEquals(claim.canonicalBytes(), durable.canonicalBytes());
            assertNull(store.get(ColumnFamily.TIMELINE, head.key()));
            final var afterQueue = queues.readTarget(budget(), physical.id(), readAuthority)
                    .orElseThrow()
                    .queue();
            assertNull(afterQueue.domains().getFirst().ordinaryHead());
            final var afterQuota = accounting(backend, targetScope, readAuthority);
            requireClaimCharge(
                    beforeQuota.aggregate().usage(), afterQuota.aggregate().usage(), claim.executionBytes());
            requireClaimCharge(beforeQuota.total().usage(), afterQuota.total().usage(), claim.executionBytes());
            assertEquals(
                    beforeQuota.aggregate().revision() + 1,
                    afterQuota.aggregate().revision());
            final var stamp = afterQuota.aggregate().mutation();
            assertTrue(stamp.isLocalClaim());
            assertEquals(source, stamp.source());
            assertEquals(sourceSequence, stamp.sequence());
            assertEquals(source, store.appliedShardLogPosition());
            assertEquals(sourceSequence, store.shardMutationSequence());
            System.out.printf(
                    "quantum=%d, cost=%d, charged_execution_bytes=%d, source_sequence_delta=%d%n",
                    quantum, cost, claim.executionBytes(), store.shardMutationSequence() - sourceSequence);
            recordTurn(credit, before, afterCredit, creditSequence - beforeSequence);
            recordTurn(accepted, afterCredit, afterClaim, store.latestSequenceNumber() - creditSequence);
        }
    }

    private static void requireWrites(
            final int count, final ShardStore.OperationStatistics before, final ShardStore.OperationStatistics after) {
        assertEquals(count, after.nativeWriteCalls() - before.nativeWriteCalls());
        assertEquals(count, after.successfulWriteCalls() - before.successfulWriteCalls());
    }

    private static void recordTurn(
            final TargetWorkerOrdinaryDrr.Turn<TargetClaimRecord> turn,
            final ShardStore.OperationStatistics before,
            final ShardStore.OperationStatistics after,
            final long nativeSequenceDelta) {
        System.out.printf(
                "%s, visits=%d, claims=%d, native_writes=%d, successful_writes=%d, native_sequence_delta=%d%n",
                turn.stop(),
                turn.targetVisits(),
                turn.claims().size(),
                after.nativeWriteCalls() - before.nativeWriteCalls(),
                after.successfulWriteCalls() - before.successfulWriteCalls(),
                nativeSequenceDelta);
    }

    private static void requireClaimCharge(
            final TargetQuotaUsage before, final TargetQuotaUsage after, final long executionBytes) {
        assertEquals(
                before.resources().amount(ACTIVE_MESSAGES), after.resources().amount(ACTIVE_MESSAGES));
        assertEquals(
                before.resources().amount(PENDING_PAYLOAD_BYTES),
                after.resources().amount(PENDING_PAYLOAD_BYTES));
        assertEquals(
                before.resources().amount(INFLIGHT_MESSAGES) + 1,
                after.resources().amount(INFLIGHT_MESSAGES));
        assertEquals(
                before.resources().amount(INFLIGHT_BYTES) + executionBytes,
                after.resources().amount(INFLIGHT_BYTES));
    }

    private static Accounting accounting(
            final TargetStoreBackend backend,
            final TargetQuotaScope target,
            final TargetStoreBackend.ReadAuthority auth) {
        return backend.guardedRead(
                budget(),
                reader -> {
                    final var aggregate = reader.aggregate();
                    final var total = reader.total(target);
                    total.requireAggregate(aggregate);
                    return new Accounting(aggregate, total);
                },
                auth);
    }

    private record Accounting(TargetQuotaAggregate aggregate, TargetQuotaTotal total) {}
}
