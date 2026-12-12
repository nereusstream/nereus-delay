package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.message;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.result;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.identity;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.leaseGuard;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.requireCurrent;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.protocol.AdapterMetadata;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalScheduleIntent;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CommandId;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.MessagePrecondition;
import com.nereusstream.delay.protocol.NativeDeliveryPolicy;
import com.nereusstream.delay.protocol.OrderingMode;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PulsarMetadata;
import com.nereusstream.delay.protocol.ScheduleCommandBody;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.TargetHeadRef;
import com.nereusstream.delay.protocol.TargetQueueState;
import com.nereusstream.delay.protocol.TargetQuotaUsage;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import com.nereusstream.delay.transport.TargetBaselinePulsarBroker;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;

/** Two strict ordering keys share one ordinary P1 execution domain across the Owner change. */
final class StrictManagedPulsarRecovery {
    static final String KEY_A = "strict-A";
    private final TargetBaselineKafkaBroker source;
    private final TargetBaselinePulsarBroker target;
    private PreparedCommand follower;
    private TargetMessageRecord originalFollower;
    private byte[] watermark;
    private long executionBytes;
    private PreparedCommand other;
    private TargetClaimRecord otherClaim;

    StrictManagedPulsarRecovery(TargetBaselineKafkaBroker source, TargetBaselinePulsarBroker target) {
        this.source = source;
        this.target = target;
    }

    // The history supplies frozen registration and original business inputs, never the previous live Store or lease.
    record Active(
            TargetBaselinePublicationFixture history,
            ShardStore store,
            TargetStoreBackend backend,
            OxiaOwnerLeaseStore leases,
            OwnerLease lease) {
        TargetStoreBackend.ReadAuthority reads() {
            return (m, s) -> leaseGuard(leases, lease, store, true);
        }

        TargetStoreBackend.CommitAuthority writes() {
            return (m, s, mutation) -> leaseGuard(leases, lease, store, true);
        }

        TargetQueueState queue() {
            final var queue = new TargetQueueSnapshotReader(backend, 1)
                    .readTarget(budget(), history.channel().context().target(), reads())
                    .orElseThrow()
                    .queue();
            history.channel().requireNewWorkProjection(queue, 1);
            assertEquals(1, queue.domains().size());
            assertNull(queue.domains().getFirst().nativeHead());
            return queue;
        }

        TargetOrderState order(TargetMessageRecord message) {
            final var locator = message.locator();
            assertEquals(OrderingMode.DELIVERY_TIME_FIFO, locator.orderingMode());
            assertEquals(NativeDeliveryPolicy.FORBID, message.nativeDeliveryPolicy());
            assertEquals(history.channel().context().domain(), locator.domain());
            final var key = TargetKeyCodec.orderState(locator.target(), locator.orderingDomain());
            final var order = TargetOrderState.decodeForStore(
                    key,
                    TargetValueEnvelope.decode(store.get(ColumnFamily.META, key), TargetOrderState.VALUE_TYPE)
                            .payload(),
                    lease.shardId(),
                    queue());
            assertEquals(TargetOrderState.OrderingContract.ADMISSION_WATERMARK, order.orderingContract());
            return order;
        }

        TargetQuotaUsage usage() {
            return backend.guardedRead(
                    budget(),
                    reader -> {
                        final var total = reader.total(history.fixture()
                                .scope
                                .forTarget(history.channel().context().target()));
                        total.requireAggregate(reader.aggregate());
                        return total.usage();
                    },
                    reads());
        }

        TargetClaimStore claims() {
            final var fixture = history.fixture();
            final var cut = store.appliedShardLogPosition();
            return new TargetClaimStore(backend, fixture.scope, fixture.lineage, 1, (kind, delta) -> {
                assertEquals(TargetQuotaDelta.LocalClaimKind.REVOKE, kind);
                assertEquals(cut, delta.mutation().source());
            });
        }

        void revoke(TargetClaimRecord claim, int operation) {
            final var before = store.appliedShardLogPosition();
            assertTrue(lease.matchesTargetPublishOwner(claim.owner()));
            final var claims = claims();
            claims.commit(claims.prepareRevoke(budget(), claim, claim.owner(), bytes(32, operation)), writes());
            assertNull(store.get(ColumnFamily.INFLIGHT, claim.key()));
            assertNull(store.get(ColumnFamily.META, claim.chargeKey()));
            assertEquals(before, store.appliedShardLogPosition());
        }
    }

    TargetPublishAdmissionStore.Applied admit(Active first) throws Exception {
        final var history = first.history();
        assertEquals(3, history.scheduleSource().offset());
        final var work = history.message().runtime().timeline();
        work.requireScheduleProjection(history.scheduleSource());
        watermark = work.ordinaryKey();
        follower = schedule(first, KEY_A, work.deliverAtEpochMs(), 3);
        requireCurrent(first.leases(), first.lease());
        final var at = source.append(follower);
        assertEquals(5, at.offset());
        apply(first, follower, at, StableCode.SCHEDULED);
        originalFollower = message(first.store(), follower);
        final var second = originalFollower.runtime().timeline();
        second.requireScheduleProjection(at);
        assertEquals(work.deliverAtEpochMs(), second.deliverAtEpochMs());
        assertArrayEquals(work.locator().orderingDomain(), second.locator().orderingDomain());
        assertTrue(Arrays.compareUnsigned(work.sourceOrderToken(), second.sourceOrderToken()) < 0);
        assertTrue(Arrays.compareUnsigned(watermark, second.ordinaryKey()) < 0);

        final var reversible = claim(first, history.schedule(), 0xc1);
        final var held = first.order(history.message());
        held.requireBarrierProjection(history.message());
        assertNull(held.lastAdmittedOrder());
        first.revoke(reversible, 0xc2);
        final var restored = first.order(history.message());
        assertNull(restored.lastAdmittedOrder());
        assertNull(restored.barrier());
        assertEquals(reversible.selected(), restored.serviceableHead());
        assertEquals(0, history.message().runtime().admissionsUsed());
        final var committed = claim(first, history.schedule(), 0xc3);
        assertNull(first.order(history.message()).lastAdmittedOrder());
        final var admission = history.admitOrdinaryClaim(committed);
        executionBytes = committed.executionBytes();
        assertEquals(6, history.admissionSource().offset());
        assertEquals(4, admission.body().bodyVersion());
        assertNull(admission.body().nativePublication());
        requireBlocked(first, GenerationAggregateState.PUBLISHING);
        return admission;
    }

    KafkaSourcePosition whileUnknown(Active next, TargetNativeRecoveryRealKafkaTest.RecoveryHold unknown)
            throws Exception {
        assertEquals(7, unknown.source().offset());
        assertEquals(unknown.source(), next.store().appliedShardLogPosition());
        final var before = requireBlocked(next, GenerationAggregateState.UNCERTAIN);
        final var work = originalFollower.runtime().timeline();
        final var locator = work.locator();
        final var expected = new TargetHeadRef(
                headKey(work), locator.messageId(), locator.generation(), work.ordinaryEligibilityAtEpochMs());
        final long now = System.currentTimeMillis();
        final long sequence = next.store().latestSequenceNumber();
        final var denied = assertThrows(IllegalStateException.class, () -> next.claims()
                .prepareClaim(
                        budget(),
                        expected,
                        unknown.authorization().activeOwner(),
                        now,
                        now + 30_000,
                        executionBytes,
                        bytes(32, 0xc4)));
        assertEquals("Target Claim selected head/control/domain changed", denied.getMessage());
        assertEquals(sequence, next.store().latestSequenceNumber());

        final var id = CommandId.random(next.lease().shardId());
        final var command = PreparedCommand.reschedule(
                next.lease().shardId(),
                id,
                follower.delayMessageId(),
                new MessagePrecondition(0L, null),
                originalFollower.deliverAtEpochMs() - 1,
                originalFollower.expireAtEpochMs(),
                id.routingId().logicalTimestampEpochMs()
                        + next.history().queue().commandPolicy().retryWindowMs());
        final var usage = next.usage();
        final Runnable current = () -> requireCurrent(next.leases(), next.lease());
        final var rejected = source.appendRecovery(command, current);
        assertEquals(8, rejected.offset());
        apply(next, command, rejected, StableCode.ORDER_BEFORE_ADMISSION_WATERMARK);
        assertEquals(before, requireBlocked(next, GenerationAggregateState.UNCERTAIN));
        final var first =
                result(next.store(), Bytes.concat(new byte[] {TargetKeyCodec.RESULT_COMMAND_TAG, 1}, id.bytes()));
        final var query =
                result(next.store(), Bytes.concat(new byte[] {TargetKeyCodec.RESULT_QUERY_TAG, 1}, id.bytes()));
        final var position = result(
                next.store(),
                Bytes.concat(new byte[] {TargetKeyCodec.RESULT_POSITION_TAG, 1}, rejected.canonicalBytes()));
        query.requireFirst(first);
        position.requireFirst(first);
        assertEquals(first.mutation(), position.mutation());
        assertArrayEquals(command.canonicalFrameDigest(), first.mutation().mutationDigest());
        assertEquals(rejected, first.mutation().source());
        assertEquals(locator.target(), first.primaryIdentity().target());
        assertNull(position.primaryIdentity().target());
        assertEquals(
                usage.add(new TargetQuotaUsage(first.recordCharge().add(query.recordCharge()), 0, 0, 0, 0)),
                next.usage());

        other = schedule(next, "strict-B", originalFollower.deliverAtEpochMs() + 1, 5);
        final var scheduled = source.appendRecovery(other, current);
        assertEquals(9, scheduled.offset());
        apply(next, other, scheduled, StableCode.SCHEDULED);
        final var b = message(next.store(), other);
        assertEquals(locator.domain(), b.locator().domain());
        assertEquals(locator.target(), b.locator().target());
        assertFalse(Arrays.equals(locator.orderingDomain(), b.locator().orderingDomain()));
        otherClaim = claim(next, other, 0xc5);
        assertEquals(before, requireBlocked(next, GenerationAggregateState.UNCERTAIN));
        assertEquals(2, next.usage().resources().amount(CapacityDimension.INFLIGHT_MESSAGES));
        return scheduled;
    }

    void afterSettlement(Active next, KafkaSourcePosition frontier) throws Exception {
        final var settled = (KafkaSourcePosition) next.store().appliedShardLogPosition();
        assertEquals(frontier.offset() + 1, settled.offset());
        assertEquals(
                GenerationAggregateState.PUBLISHED,
                message(next.store(), next.history().schedule()).aggregateState());
        final var order = next.order(originalFollower);
        assertNull(order.barrier());
        assertArrayEquals(watermark, order.lastAdmittedOrder().encodedKey());
        final var ready = order.serviceableHead();
        assertEquals(follower.delayMessageId(), ready.messageId());
        assertEquals(ready, next.queue().domains().getFirst().ordinaryHead());
        assertEquals(originalFollower, message(next.store(), follower));
        final var work = originalFollower.runtime().timeline();
        assertArrayEquals(headKey(work), ready.key());
        assertArrayEquals(
                next.store().get(ColumnFamily.TIMELINE, work.ordinaryKey()),
                next.store().get(ColumnFamily.TIMELINE, ready.key()));
        otherClaim.requireCurrent(message(next.store(), other));
        assertArrayEquals(
                otherClaim.canonicalBytes(),
                TargetValueEnvelope.decode(
                                next.store().get(ColumnFamily.INFLIGHT, otherClaim.key()), TargetClaimRecord.VALUE_TYPE)
                        .payload());
        final var usage = next.usage();
        assertEquals(2, usage.strictOrderDomains());
        assertEquals(1, usage.resources().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertEquals(otherClaim.executionBytes(), usage.resources().amount(CapacityDimension.INFLIGHT_BYTES));
        final var second = claim(next, follower, 0xc6);
        assertEquals(ready, second.selected());
        next.revoke(second, 0xc7);
        next.revoke(otherClaim, 0xc8);
        assertEquals(ready, next.queue().domains().getFirst().ordinaryHead());
        assertEquals(0, next.usage().resources().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertArrayEquals(
                watermark, next.order(originalFollower).lastAdmittedOrder().encodedKey());
        assertEquals(settled, next.store().appliedShardLogPosition());
        System.out.printf(
                "Managed strict P1 SDK SEND=1, K1 A1/A2=3/5, Admission/UNKNOWN=6/7, "
                        + "watermark rejection=8, B Claim at %d, SERVICE=%d, A2 claimed, inflight=0%n",
                frontier.offset(), settled.offset());
    }

    private TargetClaimRecord claim(Active active, PreparedCommand expected, int operation) throws Exception {
        final var claimant = active.lease()
                        .matchesTargetPublishOwner(active.history().owner())
                ? active.history().owner()
                : identity(active.lease(), 0xbd, active.history().owner().deploymentId());
        final var prior = active.store().appliedShardLogPosition();
        final var selected = active.queue().domains().getFirst().ordinaryHead();
        assertEquals(expected.delayMessageId(), selected.messageId());
        final var claim = ManagedClaimTakeover.claim(
                active.history(),
                target,
                active.leases(),
                active.lease(),
                active.store(),
                active.backend(),
                claimant,
                operation);
        assertEquals(selected, claim.selected());
        claim.requireCurrent(message(active.store(), expected));
        assertEquals(prior, active.store().appliedShardLogPosition());
        return claim;
    }

    private TargetOrderState requireBlocked(Active active, GenerationAggregateState phase) {
        final var store = active.store();
        final var lead = message(store, active.history().schedule());
        final var order = active.order(lead);
        assertEquals(phase, lead.aggregateState());
        order.requireBarrierProjection(lead);
        assertArrayEquals(watermark, order.lastAdmittedOrder().encodedKey());
        assertNull(order.serviceableHead());
        assertNull(active.queue().domains().getFirst().ordinaryHead());
        assertEquals(originalFollower, message(store, follower));
        final var work = originalFollower.runtime().timeline();
        assertFalse(work.nativeCandidate());
        assertEquals(0, originalFollower.runtime().admissionsUsed());
        assertArrayEquals(
                work.canonicalBytes(),
                TargetValueEnvelope.decode(
                                store.get(ColumnFamily.TIMELINE, work.ordinaryKey()), TargetTimelineWorkRef.VALUE_TYPE)
                        .payload());
        assertNull(store.get(ColumnFamily.TIMELINE, headKey(work)));
        final var locator = work.locator();
        for (var kind : TargetKeyCodec.CandidateKind.values()) {
            assertNull(store.get(
                    ColumnFamily.TIMELINE,
                    TargetKeyCodec.candidate(
                            kind,
                            locator.target(),
                            locator.domain(),
                            work.ordinaryEligibilityAtEpochMs(),
                            work.sourceOrderToken(),
                            locator.messageId(),
                            locator.generation())));
        }
        return order;
    }

    private static byte[] headKey(TargetTimelineWorkRef work) {
        final var locator = work.locator();
        return TargetKeyCodec.orderedHead(
                locator.target(), locator.domain(), work.ordinaryEligibilityAtEpochMs(), locator.orderingDomain());
    }

    private static PreparedCommand schedule(Active active, String key, long due, int suffix) {
        final var original = ScheduleCommandBody.decode(
                        active.history().schedule().canonicalBody())
                .intent();
        final var ordering = Bytes.utf8(key);
        final var intent = CanonicalScheduleIntent.create(
                original.profile(),
                original.retryPolicy(),
                due,
                original.expireAtEpochMs(),
                original.deliveryMode(),
                OrderingMode.DELIVERY_TIME_FIFO,
                ordering,
                bytes(4, 0x31 + suffix),
                null,
                AdapterMetadata.pulsar(new PulsarMetadata(
                        null,
                        null,
                        ordering,
                        original.adapterMetadata().pulsar().properties())),
                null,
                null,
                NativeDeliveryPolicy.FORBID);
        final long now = System.currentTimeMillis();
        return PreparedCommand.schedule(
                active.lease().shardId(),
                new UUID((now << 16) | 0x7001L, Long.MIN_VALUE | suffix),
                new UUID((now << 16) | 0x7002L, Long.MIN_VALUE | (suffix + 1)),
                intent,
                now + active.history().queue().commandPolicy().retryWindowMs());
    }

    private static void apply(Active active, PreparedCommand command, KafkaSourcePosition at, StableCode expected) {
        final var fixture = active.history().fixture();
        final var queue = active.history().queue();
        final var replay = new TargetCommandReplayStore(active.backend(), fixture.scope, fixture.lineage, 16, 1);
        assertTrue(replay.prepareReplayOrExpired(budget(), command, at).isEmpty());
        final var commands = new TargetCommandStore(active.backend(), fixture.scope, fixture.lineage, 16, 1);
        final var applied = commands.commit(
                commands.prepareFirst(
                        budget(),
                        command,
                        at,
                        queue.commandPolicy(),
                        (reader, binding, position) -> false,
                        (reader, binding) -> Optional.empty(),
                        queue.schedules(),
                        (binding, source) -> {
                            throw new AssertionError("strict inline commands need no upload");
                        }),
                active.writes());
        assertEquals(expected, applied.stableCode());
        assertArrayEquals(at.canonicalBytes(), applied.appliedSourcePosition());
        assertEquals(at, active.store().appliedShardLogPosition());
        if (expected == StableCode.ORDER_BEFORE_ADMISSION_WATERMARK) {
            assertEquals(ApplyStatus.REJECTED, applied.applyStatus());
            final var sequence = active.store().latestSequenceNumber();
            assertEquals(
                    applied,
                    replay.commit(
                            replay.prepareReplayOrExpired(budget(), command, at).orElseThrow(),
                            (m, s, mutation) -> {
                                throw new AssertionError("same-position rejection must not write");
                            },
                            active.reads()));
            assertEquals(sequence, active.store().latestSequenceNumber());
        }
    }
}
