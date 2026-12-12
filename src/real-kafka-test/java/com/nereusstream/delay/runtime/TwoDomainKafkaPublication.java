package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.protocol.CapacityDimension.ACTIVE_MESSAGES;
import static com.nereusstream.delay.protocol.CapacityDimension.INFLIGHT_BYTES;
import static com.nereusstream.delay.protocol.CapacityDimension.INFLIGHT_MESSAGES;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.guard;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.DestinationPhysicalAdmission;
import com.nereusstream.delay.adapter.DestinationPhysicalAdmission.TargetChannelSpec;
import com.nereusstream.delay.ownership.TargetWorkerOrdinaryDrr;
import com.nereusstream.delay.ownership.TargetWorkerOrdinaryDrrTestBridge;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetChannelIdentity;
import com.nereusstream.delay.protocol.TargetDomainState;
import com.nereusstream.delay.protocol.TargetQueueState;
import com.nereusstream.delay.protocol.TargetQuotaUsage;
import com.nereusstream.delay.scheduler.SchedulerBudget;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/** One physical K1 Target with two independently controlled ordinary channels and a single DRR share. */
final class TwoDomainKafkaPublication {
    private static final int K = 2;
    private static final TargetStoreBackend.ReadAuthority READS = (metadata, scope) -> guard();

    private TwoDomainKafkaPublication() {}

    static void run(Path directory) throws Exception {
        final long deadline = System.currentTimeMillis() + 240_000;
        final var fixture = new TargetProtocolStoreTestFixture(deadline, deadline);
        final var config = ShardStoreConfig.defaults(directory);
        try (var broker = new TargetBaselineKafkaBroker(
                        required("kafkaBootstrap"),
                        required("kafkaSourceTopic") + "-domains",
                        required("kafkaTargetTopic") + "-domains",
                        fixture.scope.shard());
                var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config)) {
            final TargetBaselinePublicationFixture a;
            final TargetBaselinePublicationFixture b;
            final TargetBaselinePublicationRealKafkaTest.Delivered delivered;
            final long sequence;
            final byte[] total;
            final Pending pending;
            try (var store = ShardStore.createTarget(config, fixture.scope.shard(), resources)) {
                final var source = new TargetBaselinePublicationFixture.Source() {
                    @Override
                    public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
                        return broker.append(mutation);
                    }

                    @Override
                    public KafkaSourcePosition append(PreparedCommand command) throws Exception {
                        return broker.append(command);
                    }
                };
                final var opened = TargetBaselinePublicationFixture.openShard(store, fixture, source, null);
                final var seed = TargetBaselinePublicationFixture.defaultQueueSeed(fixture);
                final var limit = new TargetQuotaUsage(seed.limit().resources(), 1, K, 0, 1);
                final var artifacts = TargetBaselinePublicationRealKafkaTest.artifacts();
                a = TargetBaselinePublicationFixture.onShard(
                        store,
                        fixture,
                        opened,
                        broker.target(),
                        artifacts,
                        source,
                        null,
                        new TargetBaselinePublicationFixture.QueueSeed(
                                limit, seed.grantId(), seed.grantOperation(), seed.membershipOperation(), 1, K, null),
                        "member",
                        0x91);
                b = TargetBaselinePublicationFixture.onShard(
                        store,
                        fixture,
                        opened,
                        broker.target(),
                        artifacts,
                        source,
                        null,
                        new TargetBaselinePublicationFixture.QueueSeed(
                                limit, seed.grantId(), seed.grantOperation(), bytes(32, 0x84), 3, K, a),
                        "member",
                        0x92);
                final var queue = queue(opened.backend(), a.channel());
                final var first = domain(queue, a.channel());
                final var second = domain(queue, b.channel());
                assertNotEquals(first.domain(), second.domain());
                assertArrayEquals(first.dispatchCompatibilityRef(), second.dispatchCompatibilityRef());
                assertFalse(Arrays.equals(first.controlScopeRef(), second.controlScopeRef()));
                assertEquals(a.destination().ref(), b.destination().ref());
                assertEquals(a.schedule().delayMessageId(), first.ordinaryHead().messageId());
                assertEquals(
                        b.schedule().delayMessageId(), second.ordinaryHead().messageId());
                assertTrue(first.ordinaryHead().timeEpochMs()
                        < second.ordinaryHead().timeEpochMs());
                pending = Pending.capture(store, a, first);
                delivered = publish(broker, a, b, pending, second);
                requireHeads(store, opened.backend(), a, b, pending);
                total = requireAccounting(opened.backend(), b, 1, 0, 0);
                sequence = store.shardMutationSequence();
            }
            try (var store = ShardStore.openTarget(config, fixture.scope.shard(), resources)) {
                final var reopened = TargetStoreBootstrap.reopenForArchiveRecovery(
                        store,
                        fixture.scope,
                        new TargetStoreBackend.WriteLimits(128, 4 << 20),
                        budget(),
                        READS,
                        TargetRootCheckpointIntegrationTest.LEDGER);
                final var deps = reopened.dependencies()
                        .authenticateAdmissionImages(
                                b.admissionInputs(),
                                4L << 20,
                                budget(),
                                (image, result) -> TargetBaselineCheckpointRealKafkaTest.original(
                                        broker, image.image(), (KafkaSourcePosition) image.source()),
                                b.originalAdmissionAuthority(broker::requireOpen),
                                broker::requireOpen);
                assertEquals(
                        1,
                        deps.requireOutcomeImages(
                                        b.outcomeInputs(),
                                        4L << 20,
                                        budget(),
                                        TargetBaselineCheckpointRealKafkaTest.outcomes(deps, b, broker, delivered),
                                        broker::requireOpen)
                                .size());
                broker.requireOnlyPublished(delivered.request());
                requireHeads(store, reopened.backend(), a, b, pending);
                assertArrayEquals(total, requireAccounting(reopened.backend(), b, 1, 0, 0));
                assertEquals(sequence, store.shardMutationSequence());
                assertEquals(b.outcomeSource(), store.appliedShardLogPosition());
            }
        }
    }

    private static TargetBaselinePublicationRealKafkaTest.Delivered publish(
            TargetBaselineKafkaBroker broker,
            TargetBaselinePublicationFixture a,
            TargetBaselinePublicationFixture b,
            Pending pending,
            TargetDomainState second)
            throws Exception {
        final var first = pending.domain();
        final String cluster = broker.target().resource().kafka().authenticatedClusterId();
        final var pool = new DestinationPhysicalAdmission(2, 2L << 20);
        pool.registerTargetCluster(cluster, 2, 2L << 20);
        final var specs = Map.of(
                first.domain(),
                new TargetChannelSpec(a.channel(), broker.target(), 1, 1 << 20, 1, 1 << 20),
                second.domain(),
                new TargetChannelSpec(b.channel(), broker.target(), 1, 1 << 20, 1, 1 << 20));
        for (var spec : specs.values()) {
            pool.registerTargetChannel(spec);
            pool.openTargetReady(spec.channel());
        }
        final var costs = new TargetHeadCostProbe(b.backend(), b.fixture().scope, K);
        final var earlier = costs.probe(budget(), first.ordinaryHead(), READS);
        final var later = costs.probe(budget(), second.ordinaryHead(), READS);
        final long wait = later.deliverAtEpochMs() - System.currentTimeMillis();
        assertTrue(wait <= 5000);
        if (wait > 0) {
            TimeUnit.MILLISECONDS.sleep(wait);
        }
        final long now = System.currentTimeMillis();
        assertTrue(
                later.deliverAtEpochMs() <= now && now < Math.min(earlier.expireAtEpochMs(), later.expireAtEpochMs()));
        final var held = pool.tryAcquireTarget(a.channel(), earlier.executionBytes());
        assertTrue(held.granted());
        try (var permit = held.reservation()) {
            final var occupied = pool.targetChannelSnapshot(a.channel());
            assertEquals(1, occupied.activeRequests());
            assertEquals(0, occupied.zombieRequests());
            final var refused = pool.tryAcquireTarget(a.channel(), earlier.executionBytes());
            if (refused.granted()) {
                refused.reservation().close();
            }
            assertEquals(DestinationPhysicalAdmission.Rejection.ZOMBIE_CAPACITY, refused.rejection());
            final Runnable requireHeld = () -> {
                assertEquals(DestinationPhysicalAdmission.ReservationState.IN_FLIGHT, permit.state());
                assertEquals(occupied, pool.targetChannelSnapshot(a.channel()));
                broker.requireOpen();
            };
            requireHeld.run();
            assertEquals(1, pool.clusterSnapshot(cluster).activeRequests());
            assertEquals(1, pool.workerSnapshot().activeRequests());
            requireAccounting(b.backend(), b, 2, 0, 0);
            final var claim = select(b, earlier, later, now, specs, pool, costs, requireHeld);
            requireHeld.run();
            assertEquals(0, pool.targetChannelSnapshot(b.channel()).activeRequests());
            requireAccounting(b.backend(), b, 2, 1, claim.executionBytes());
            pending.requireUnchanged(a.store(), a);
            final var applied = b.admitOrdinaryClaim(claim);
            assertEquals(4, applied.body().bodyVersion());
            applied.body().channel().requireExactFrozenIdentity(b.channel());
            assertEquals(b.admissionSource(), applied.source());
            requireAccounting(b.backend(), b, 2, 1, claim.executionBytes());
            pending.requireUnchanged(a.store(), a);
            final var admission = b.attemptBudget();
            final var sent = TargetBaselinePublicationRealKafkaTest.completePublication(
                    b, () -> broker.adapter(b.channel()), broker::requirePublished, requireHeld, true, pool);
            requireHeld.run();
            pending.requireUnchanged(a.store(), a);
            final var resolved = b.attemptBudget();
            assertFalse(admission.commitment().isZero());
            assertEquals(admission.commitment(), resolved.commitment());
            assertEquals(resolved.commitment(), resolved.effectiveCharge());
            assertNull(resolved.floorDigest());
            assertEquals(1, pool.clusterSnapshot(cluster).activeRequests());
            return sent;
        } finally {
            assertEquals(0, pool.workerSnapshot().activeRequests());
            assertEquals(0, pool.clusterSnapshot(cluster).activeBytes());
            for (var spec : specs.values()) {
                pool.closeTargetReady(spec.channel());
                pool.unregisterTargetChannel(spec.channel());
            }
        }
    }

    private static TargetClaimRecord select(
            TargetBaselinePublicationFixture state,
            TargetHeadCostProbe.Cost a,
            TargetHeadCostProbe.Cost b,
            long now,
            Map<TargetKeyCodec.Domain, TargetChannelSpec> specs,
            DestinationPhysicalAdmission pool,
            TargetHeadCostProbe costs,
            Runnable requireHeld) {
        final long elapsed = TimeUnit.SECONDS.toNanos(30);
        final long quantum = Math.max(a.schedulingCost(), b.schedulingCost());
        final var visited = new ArrayList<TargetKeyCodec.Domain>();
        final var store = state.store();
        final var source = store.appliedShardLogPosition();
        final long sequence = store.shardMutationSequence();
        final long writes = store.operationStatistics().nativeWriteCalls();
        final var turns = TargetWorkerOrdinaryDrrTestBridge.eligibleClaimTurns(
                state.fixture().scope.shard(),
                new TargetQueueSnapshotReader(state.backend(), K),
                costs,
                READS,
                TargetProtocolStoreTestFixture::budget,
                now,
                new TargetWorkerOrdinaryDrr.Limits(quantum, quantum, quantum, 1, 4096, 32L << 20, elapsed),
                new SchedulerBudget(1, quantum, elapsed),
                cost -> {
                    final var spec = specs.get(cost.head().domain());
                    spec.channel().requireNewWorkProjection(cost.queue(), 1);
                    visited.add(cost.head().domain());
                    final var actual = pool.targetChannelSnapshot(spec.channel());
                    // These channels have the same cap on active and potentially zombie requests.
                    if (!actual.ready()
                            || actual.blocked()
                            || actual.activeRequests() >= spec.maxZombieRequests()
                            || cost.executionBytes() > spec.maxZombieBytes() - actual.activeBytes()) {
                        return Optional.empty();
                    }
                    return Optional.of(() -> claim(state, cost, now, spec.channel(), pool, requireHeld));
                });
        visited.clear(); // Freeze sampled eligibility without reserving either channel.
        assertEquals(1, pool.workerSnapshot().activeRequests());
        final var turn = turns.get();
        assertEquals(List.of(a.head().domain(), b.head().domain()), visited);
        assertEquals(1, turn.targetVisits());
        assertEquals(b.schedulingCost(), turn.schedulingBytes());
        assertEquals(1, turn.claims().size());
        final var claim = turn.claims().getFirst();
        assertEquals(b.head(), claim.selected());
        assertEquals(b.executionBytes(), claim.executionBytes());
        assertEquals(source, store.appliedShardLogPosition());
        assertEquals(sequence, store.shardMutationSequence());
        assertEquals(writes + 1, store.operationStatistics().nativeWriteCalls());
        assertNull(store.get(ColumnFamily.TIMELINE, b.head().key()));
        System.out.printf(
                "K=2 visits=%d charged=%d order=%s A held, B Claim bytes=%d%n",
                turn.targetVisits(), turn.schedulingBytes(), visited, claim.executionBytes());
        return claim;
    }

    private static TargetClaimRecord claim(
            TargetBaselinePublicationFixture state,
            TargetHeadCostProbe.Cost cost,
            long now,
            TargetChannelIdentity channel,
            DestinationPhysicalAdmission pool,
            Runnable requireHeld) {
        final var fixture = state.fixture();
        final var source = state.store().appliedShardLogPosition();
        final var claims = new TargetClaimStore(state.backend(), fixture.scope, fixture.lineage, K, (kind, delta) -> {
            assertEquals(TargetQuotaDelta.LocalClaimKind.CLAIM, kind);
            assertEquals(source, delta.mutation().source());
        });
        final var prepared = claims.prepareClaim(
                budget(), cost.head(), state.owner(), now, now + 30_000, cost.executionBytes(), bytes(32, 0x95));
        final var acquired = new ArrayList<DestinationPhysicalAdmission.Reservation>(1);
        claims.commit(prepared, (metadata, scope, mutation) -> {
            assertTrue(acquired.isEmpty());
            final var decision = pool.tryAcquireTarget(channel, cost.executionBytes());
            assertTrue(decision.granted());
            acquired.add(decision.reservation());
            return new TargetStoreBackend.CommitGuard() {
                @Override
                public void requireCurrent() {
                    requireHeld.run();
                    assertEquals(
                            DestinationPhysicalAdmission.ReservationState.IN_FLIGHT,
                            decision.reservation().state());
                    assertEquals(2, pool.workerSnapshot().activeRequests());
                    assertTrue(System.currentTimeMillis() < prepared.claim().deadlineEpochMs());
                }

                @Override
                public void close() {
                    decision.reservation().close();
                }
            };
        });
        assertEquals(
                DestinationPhysicalAdmission.ReservationState.RELEASED,
                acquired.getFirst().state());
        return prepared.claim();
    }

    private static TargetQueueState queue(TargetStoreBackend backend, TargetChannelIdentity channel) {
        final var queue = new TargetQueueSnapshotReader(backend, K)
                .readTarget(budget(), channel.context().target(), READS)
                .orElseThrow()
                .queue();
        assertEquals(K, queue.domains().size());
        return queue;
    }

    private static TargetDomainState domain(TargetQueueState queue, TargetChannelIdentity channel) {
        channel.requireNewWorkProjection(queue, 1);
        return queue.domains().get(channel.context().domain().slot());
    }

    private static byte[] requireAccounting(
            TargetStoreBackend backend,
            TargetBaselinePublicationFixture state,
            long active,
            long inflight,
            long bytes) {
        return backend.guardedRead(
                budget(),
                reader -> {
                    final var aggregate = reader.aggregate();
                    final var total = reader.total(state.fixture()
                            .scope
                            .forTarget(state.channel().context().target()));
                    total.requireAggregate(aggregate);
                    for (var usage : List.of(aggregate.usage(), total.usage())) {
                        assertEquals(1, usage.targets());
                        assertEquals(K, usage.executionDomains());
                        assertEquals(active, usage.resources().amount(ACTIVE_MESSAGES));
                        assertEquals(inflight, usage.resources().amount(INFLIGHT_MESSAGES));
                        assertEquals(bytes, usage.resources().amount(INFLIGHT_BYTES));
                    }
                    return total.canonicalBytes();
                },
                READS);
    }

    private record Pending(TargetDomainState domain, byte[] message, byte[] due, byte[] slot) {
        private static Pending capture(
                ShardStore store, TargetBaselinePublicationFixture state, TargetDomainState domain) {
            final byte[] due =
                    store.get(ColumnFamily.TIMELINE, domain.ordinaryHead().key());
            assertNotNull(due);
            final var message = state.message();
            assertEquals(GenerationAggregateState.SCHEDULED, message.aggregateState());
            assertTrue(message.runtime().attemptObligations().isEmpty());
            final byte[] slot = store.get(
                    ColumnFamily.META,
                    TargetKeyCodec.channelSlot(state.channel().context().producerIdentity()));
            assertNotNull(slot);
            return new Pending(domain, message.canonicalBytes(), due, slot);
        }

        private void requireUnchanged(ShardStore store, TargetBaselinePublicationFixture state) {
            assertArrayEquals(
                    message,
                    TargetBaselinePublicationFixture.message(store, state.schedule())
                            .canonicalBytes());
            assertArrayEquals(
                    due, store.get(ColumnFamily.TIMELINE, domain.ordinaryHead().key()));
            assertArrayEquals(
                    slot,
                    store.get(
                            ColumnFamily.META,
                            TargetKeyCodec.channelSlot(state.channel().context().producerIdentity())));
        }
    }

    private static void requireHeads(
            ShardStore store,
            TargetStoreBackend backend,
            TargetBaselinePublicationFixture a,
            TargetBaselinePublicationFixture b,
            Pending pending) {
        final var queue = queue(backend, a.channel());
        assertEquals(pending.domain(), domain(queue, a.channel()));
        assertNull(domain(queue, b.channel()).ordinaryHead());
        pending.requireUnchanged(store, a);
        assertEquals(
                GenerationAggregateState.PUBLISHED,
                TargetBaselinePublicationFixture.message(store, b.schedule()).aggregateState());
        TargetBaselinePublicationFixture.requireNewWork(backend, a.channel(), a.fixture());
        TargetBaselinePublicationFixture.requireNewWork(backend, b.channel(), b.fixture());
        TargetBaselinePublicationFixture.assertSystemResult(store, b.admission(), b.admissionSource());
        TargetBaselinePublicationFixture.assertSystemResult(store, b.outcome(), b.outcomeSource());
    }
}
