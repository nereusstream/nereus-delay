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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.TargetWorkerOrdinaryDrr;
import com.nereusstream.delay.ownership.TargetWorkerOrdinaryDrrTestBridge;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlRole;
import com.nereusstream.delay.protocol.ControlRoleSet;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.TargetQuotaAggregate;
import com.nereusstream.delay.protocol.TargetQuotaScope;
import com.nereusstream.delay.protocol.TargetQuotaTotal;
import com.nereusstream.delay.protocol.TargetQuotaUsage;
import com.nereusstream.delay.scheduler.SchedulerBudget;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TargetStoreFairnessTest {
    @TempDir
    Path root;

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
