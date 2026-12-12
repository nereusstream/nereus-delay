package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.protocol.CapacityDimension.INFLIGHT_BYTES;
import static com.nereusstream.delay.protocol.CapacityDimension.INFLIGHT_MESSAGES;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.assertSystemResult;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.connect;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.identity;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.leaseGuard;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.requireCurrent;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.requirePublishWriter;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.DestinationPhysicalAdmission;
import com.nereusstream.delay.adapter.DestinationPhysicalAdmission.Rejection;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.OxiaSyncOwnerLeaseBackend;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.ownership.TargetWorkerOwnerActivation;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.protocol.TargetQuotaScope;
import com.nereusstream.delay.protocol.TargetQuotaUsage;
import com.nereusstream.delay.scheduler.WorkClassExecutionRegistry;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Two Source partitions, independent signed stores and channels, one physical destination and permit pool. */
class TargetSiblingKafkaPublicationRealTest {
    @TempDir
    Path directory;

    @Test
    @Tag("real-service")
    void publishesOnSiblingWhileInterruptedShardAwaitsRecovery() throws Exception {
        TargetBaselinePublicationRealKafkaTest.requireSdk();
        final var endpoint = Objects.requireNonNull(System.getenv("NEREUS_DELAY_OXIA_ENDPOINT"));
        final var prefix = "target-siblings/" + UUID.randomUUID();
        final var deadline = System.currentTimeMillis() + 240_000;
        final var x = new TargetProtocolStoreTestFixture(deadline, deadline, 1);
        final var y = new TargetProtocolStoreTestFixture(deadline, deadline, 0);
        final var pool = new DestinationPhysicalAdmission(1, 1 << 20);
        final var classes = TargetBaselinePublicationRealKafkaTest.workClasses();
        try (var first = new TargetBaselineKafkaBroker(
                        required("kafkaBootstrap"),
                        required("kafkaSourceTopic"),
                        required("kafkaTargetTopic"),
                        x.scope.shard());
                var second = first.sibling(y.scope.shard())) {
            assertEquals(first.target(), second.target());
            final var cluster = first.target().resource().kafka().authenticatedClusterId();
            pool.registerTargetCluster(cluster, 1, 1 << 20);
            final var idle = pool.workerSnapshot();
            final var clusterIdle = pool.clusterSnapshot(cluster);
            final var path = directory.resolve("interrupted");
            try (var sibling = new Original(endpoint, prefix, second, pool)) {
                final var right = sibling.open(directory.resolve("sibling"), y);
                final var originalY = sibling.owner;
                final var readyY = pool.targetChannelSnapshot(right.channel());
                assertTrue(readyY.ready());
                final var yView = right.store().captureReadView();
                final TargetNativeRecoveryRealKafkaTest.PriorAdmission prior;
                final TargetBaselinePublicationRealKafkaTest.Delivered interrupted;
                try (var original = new Original(endpoint, prefix, first, pool)) {
                    final var left = original.open(path, x);
                    assertEquals(
                            left.scheduleSource().nativeTopicUuid(),
                            right.scheduleSource().nativeTopicUuid());
                    assertNotEquals(
                            left.scheduleSource().shardId(),
                            right.scheduleSource().shardId());
                    assertNotEquals(
                            left.schedule().delayMessageId(), right.schedule().delayMessageId());
                    assertFalse(Arrays.equals(original.owner.sessionIdentity(), originalY.sessionIdentity()));
                    final var a = left.channel().context();
                    final var b = right.channel().context();
                    assertEquals(a.target(), b.target());
                    assertArrayEquals(a.dispatchCompatibilityRef(), b.dispatchCompatibilityRef());
                    assertFalse(Arrays.equals(a.accountingIncarnation(), b.accountingIncarnation()));
                    assertFalse(Arrays.equals(a.producerIdentity(), b.producerIdentity()));
                    assertFalse(Arrays.equals(
                            left.channel().encodedKey(), right.channel().encodedKey()));
                    assertTrue(pool.targetChannelSnapshot(left.channel()).ready());
                    interrupted = original.publish(classes, false);
                    assertEquals(
                            CurrentSendWorkKind.PUBLISHING,
                            left.message().runtime().currentWorkKind());
                    assertEquals(
                            TargetQuotaAttemptBudget.Phase.ADMITTED,
                            left.attemptBudget().phase());
                    prior = new TargetNativeRecoveryRealKafkaTest.Prior(
                                    x,
                                    left.retryPolicy(),
                                    left.admission(),
                                    left.admissionSource(),
                                    left.attemptBudget(),
                                    original.owner,
                                    left.store().metadata().storeIncarnation())
                            .evidence();
                    assertEquals(readyY, pool.targetChannelSnapshot(right.channel()));
                }
                assertTrue(sibling.leases.current(x.scope.shard()).isEmpty());
                requireCurrent(sibling.leases, originalY);
                assertEquals(readyY, pool.targetChannelSnapshot(right.channel()));
                right.store().withReadView(yView, () -> null);
                assertEquals(idle, pool.workerSnapshot());
                assertEquals(clusterIdle, pool.clusterSnapshot(cluster));
                final var published = sibling.publish(classes, true);
                assertFalse(Arrays.equals(
                        prior.attempt().publishAttemptId(),
                        right.attemptBudget().publishAttemptId()));
                assertNotEquals(
                        prior.attempt().primaryIdentity(), right.attemptBudget().primaryIdentity());
                assertNotEquals(
                        prior.attempt().tenantIdentity(), right.attemptBudget().tenantIdentity());
                requireAccount(
                        right.store(),
                        right.backend(),
                        right.attemptBudget(),
                        prior.attempt(),
                        0,
                        sibling.leases,
                        originalY);
                assertEquals(readyY, pool.targetChannelSnapshot(right.channel()));
                requireCurrent(sibling.leases, originalY);
                recover(path, endpoint, prefix, first, prior, sibling);
                first.requirePublishedPair(interrupted.request(), published.request());
                assertEquals(idle, pool.workerSnapshot());
                assertEquals(clusterIdle, pool.clusterSnapshot(cluster));
            }
        }
    }

    private static void recover(
            Path path,
            String endpoint,
            String prefix,
            TargetBaselineKafkaBroker broker,
            TargetNativeRecoveryRealKafkaTest.PriorAdmission prior,
            Original sibling)
            throws Exception {
        final var config = ShardStoreConfig.defaults(path);
        final var shard = prior.scope().shard();
        final var right = sibling.state;
        final var yView = right.store().captureReadView();
        final var yBudget = right.attemptBudget();
        try (var session = connect(endpoint, "default", "successor", prefix);
                var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var store = ShardStore.openTarget(config, shard, resources)) {
            final var leases = new OxiaOwnerLeaseStore(session.backend());
            assertTrue(leases.current(shard).isEmpty());
            assertFalse(Arrays.equals(session.sessionIdentity(), prior.lease().sessionIdentity()));
            assertEquals(prior.source(), store.appliedShardLogPosition());
            assertArrayEquals(prior.storeIncarnation(), store.metadata().storeIncarnation());
            assertSystemResult(store, prior.admission(), prior.source());
            final var barrier = broker.requireOriginalAndCaptureBarrier(prior.admission(), prior.source());
            assertEquals(prior.source().offset() + 1, barrier.exclusiveOffset());
            final var assignment = new SourceAssignment(shard, bytes(32, 0xa8), 2, barrier);
            final var lease = leases.acquire(
                            assignment, "replacement", session.sessionIdentity(), System.currentTimeMillis(), 120_000)
                    .orElseThrow();
            assertEquals(prior.lease().ownerEpoch() + 1, lease.ownerEpoch());
            final var reopened = TargetStoreBootstrap.reopen(
                    store,
                    prior.scope(),
                    new TargetStoreBackend.WriteLimits(128, 4 << 20),
                    budget(),
                    (m, s) -> leaseGuard(leases, lease, store, false),
                    new TargetCheckpointRootVerifier.LedgerAuditLimits(8192, 32L << 20, 32_768, 64L << 20));
            final var active = TargetWorkerOwnerActivation.activate(
                    reopened, store, assignment, lease, leases, System::currentTimeMillis);
            try {
                requireCurrent(leases, sibling.owner);
                right.store().withReadView(yView, () -> null);
                right.assertPublished();
                sibling.close();
                assertTrue(leases.current(sibling.owner.shardId()).isEmpty());
                requireCurrent(leases, active);
                final var hold = TargetNativeRecoveryRealKafkaTest.appendRecoveryUnknown(
                        broker, store, reopened.backend(), prior, leases, active);
                final var retained = TargetQuotaAttemptBudget.decode(TargetValueEnvelope.decode(
                                store.get(ColumnFamily.META, prior.attempt().key()),
                                TargetQuotaAttemptBudget.VALUE_TYPE)
                        .payload());
                requireAccount(store, reopened.backend(), retained, yBudget, 1, leases, active);
                assertEquals(
                        hold.source().offset() + 1,
                        broker.requireOriginalAndCaptureBarrier(hold.mutation(), hold.source())
                                .exclusiveOffset());
                assertSystemResult(store, prior.admission(), prior.source());
                System.out.println("Sibling K1 X=" + shard.partition() + ", epochs="
                        + prior.lease().ownerEpoch() + "->"
                        + active.ownerEpoch() + ", admission=" + prior.source().offset() + ", UNKNOWN="
                        + hold.source().offset()
                        + ", inflight=1. Y=" + sibling.owner.shardId().partition() + ", PUBLISHED="
                        + right.outcomeSource().offset()
                        + ", inflight=0");
            } finally {
                assertTrue(leases.release(active));
            }
        }
    }

    private static void requireAccount(
            ShardStore store,
            TargetStoreBackend backend,
            TargetQuotaAttemptBudget attempt,
            TargetQuotaAttemptBudget other,
            long inflight,
            OxiaOwnerLeaseStore leases,
            OwnerLease owner) {
        final var primary = attempt.primaryIdentity();
        assertEquals(owner.shardId(), primary.shard());
        final var scope = new TargetQuotaScope(owner.shardId(), attempt.tenantScope(), primary.target());
        backend.guardedRead(
                budget(),
                reader -> {
                    assertNull(reader.get(ColumnFamily.META, other.key()));
                    assertNull(reader.get(
                            ColumnFamily.META, other.primaryIdentity().key()));
                    final var aggregate = reader.aggregate();
                    final var total = reader.total(scope);
                    final var counter = reader.counter(primary);
                    final var mirror = reader.counter(attempt.tenantIdentity());
                    total.requireAggregate(aggregate);
                    total.requireCounter(counter);
                    assertEquals(primary, counter.identity());
                    assertEquals(attempt.tenantIdentity(), mirror.identity());
                    assertEquals(new TargetQuotaUsage(counter.usage().resources(), 1, 1, 0, 1), counter.usage());
                    assertEquals(counter.usage(), total.usage());
                    assertEquals(new TargetQuotaUsage(counter.usage().resources(), 0, 0, 0, 0), mirror.usage());
                    for (var usage : List.of(aggregate.usage(), total.usage(), counter.usage(), mirror.usage())) {
                        assertEquals(inflight, usage.resources().amount(INFLIGHT_MESSAGES));
                        assertEquals(
                                inflight * attempt.executionBytes(),
                                usage.resources().amount(INFLIGHT_BYTES));
                    }
                    return reader.auditLedger();
                },
                (m, s) -> leaseGuard(leases, owner, store, true));
    }

    private static final class Original implements TargetBaselinePublicationFixture.Source, java.io.Closeable {
        private final TargetBaselineKafkaBroker broker;
        private final DestinationPhysicalAdmission pool;
        private final OxiaSyncOwnerLeaseBackend.ClientHandle session;
        private final OxiaOwnerLeaseStore leases;
        private OwnerLease owner;
        private TargetBaselinePublicationFixture state;
        private boolean closed;

        Original(String endpoint, String prefix, TargetBaselineKafkaBroker broker, DestinationPhysicalAdmission pool)
                throws Exception {
            this.broker = broker;
            this.pool = pool;
            session = connect(endpoint, "default", "original", prefix);
            leases = new OxiaOwnerLeaseStore(session.backend());
        }

        TargetBaselinePublicationFixture open(Path path, TargetProtocolStoreTestFixture fixture) throws Exception {
            final int part = fixture.scope.shard().partition();
            state = TargetBaselinePublicationFixture.open(
                    path,
                    fixture,
                    broker.target(),
                    TargetBaselinePublicationRealKafkaTest.artifacts(),
                    this,
                    null,
                    null,
                    (store, root, image, at) -> {
                        final var barrier = broker.requireOriginalAndCaptureBarrier(image, at);
                        assertEquals(at.offset() + 1, barrier.exclusiveOffset());
                        final var assignment = new SourceAssignment(at.shardId(), bytes(32, 0xa0 + part), 1, barrier);
                        final var lease = leases.acquire(
                                        assignment,
                                        "owner-" + part,
                                        session.sessionIdentity(),
                                        System.currentTimeMillis(),
                                        120_000)
                                .orElseThrow();
                        owner = TargetWorkerOwnerActivation.activate(
                                root, store, assignment, lease, leases, System::currentTimeMillis);
                        return identity(owner, 0xb0 + part);
                    },
                    null);
            pool.registerTargetChannel(new DestinationPhysicalAdmission.TargetChannelSpec(
                    state.channel(), broker.target(), 1, 1 << 20, 1, 1 << 20));
            pool.openTargetReady(state.channel());
            broker.requireOriginal(state.schedule(), state.scheduleSource());
            return state;
        }

        @Override
        public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
            if (owner != null) {
                if (mutation.type() == SystemMutationType.TARGET_PUBLISH_ADMISSION
                        || mutation.type() == SystemMutationType.PUBLISH_OUTCOME) {
                    requirePublishWriter(leases, owner, mutation);
                } else {
                    requireCurrent(leases, owner);
                }
            }
            return broker.append(mutation);
        }

        @Override
        public KafkaSourcePosition append(PreparedCommand command) throws Exception {
            requireCurrent(leases, owner);
            return broker.append(command);
        }

        TargetBaselinePublicationRealKafkaTest.Delivered publish(WorkClassExecutionRegistry classes, boolean finish)
                throws Exception {
            final long wait = state.deliverAtEpochMs() - System.currentTimeMillis();
            if (wait > 0) {
                assertTrue(wait < 5_000);
                TimeUnit.MILLISECONDS.sleep(wait);
            }
            final var fixture = state.fixture();
            final var store = state.store();
            final var channel = state.channel();
            final TargetStoreBackend.ReadAuthority reads = (m, s) -> leaseGuard(leases, owner, store, true);
            final var queue = new TargetQueueSnapshotReader(state.backend(), 1)
                    .readTarget(budget(), broker.target().id(), reads)
                    .orElseThrow()
                    .queue();
            channel.requireNewWorkProjection(queue, 1);
            final var head = queue.domains().getFirst().ordinaryHead();
            final var cost = new TargetHeadCostProbe(state.backend(), fixture.scope, 1).probe(budget(), head, reads);
            final var now = System.currentTimeMillis();
            final var frontier = store.appliedShardLogPosition();
            final var claims =
                    new TargetClaimStore(state.backend(), fixture.scope, fixture.lineage, 1, (kind, delta) -> {
                        assertEquals(TargetQuotaDelta.LocalClaimKind.CLAIM, kind);
                        assertEquals(frontier, delta.mutation().source());
                    });
            final var plan = claims.prepareClaim(
                    budget(),
                    head,
                    state.owner(),
                    now,
                    now + 30_000,
                    cost.executionBytes(),
                    bytes(32, 0xc1 + fixture.scope.shard().partition()));
            claims.commit(plan, (metadata, scope, mutation) -> {
                final var guard = leaseGuard(leases, owner, store, true);
                final var permit = pool.tryAcquireTarget(channel, cost.executionBytes());
                assertTrue(permit.granted());
                return new TargetStoreBackend.CommitGuard() {
                    @Override
                    public void requireCurrent() {
                        guard.requireCurrent();
                        assertEquals(
                                DestinationPhysicalAdmission.ReservationState.IN_FLIGHT,
                                permit.reservation().state());
                        assertTrue(System.currentTimeMillis() < plan.claim().deadlineEpochMs());
                    }

                    @Override
                    public void close() {
                        permit.reservation().close();
                        guard.close();
                    }
                };
            });
            assertEquals(0, pool.workerSnapshot().activeRequests());
            assertEquals(frontier, store.appliedShardLogPosition());
            final var admission = state.admitOrdinaryClaim(plan.claim());
            assertEquals(4, admission.body().bodyVersion());
            channel.requireExactFrozenIdentity(admission.body().channel());
            final var admitted = state.attemptBudget();
            final var delivered = TargetBaselinePublicationRealKafkaTest.completePublication(
                    state,
                    () -> broker.adapter(channel),
                    (request, result) -> {
                        broker.requirePublished(request, result);
                        if (!finish) {
                            pool.closeTargetReady(channel);
                        }
                    },
                    () -> requireCurrent(leases, owner),
                    finish,
                    pool,
                    classes);
            assertSystemResult(store, state.admission(), state.admissionSource());
            if (finish) {
                assertEquals(admitted.commitment(), state.attemptBudget().commitment());
                assertEquals(admitted.allocated(), state.attemptBudget().allocated());
                assertEquals(admitted.commitment(), state.attemptBudget().effectiveCharge());
                assertNull(state.attemptBudget().floorDigest());
            } else {
                assertEquals(
                        Rejection.TARGET_CHANNEL_NOT_READY,
                        pool.tryAcquireTarget(channel, 1).rejection());
                assertArrayEquals(
                        admitted.canonicalBytes(), state.attemptBudget().canonicalBytes());
            }
            return delivered;
        }

        @Override
        public void close() throws IOException {
            if (closed) {
                return;
            }
            closed = true;
            try (session) {
                try {
                    if (state != null) {
                        try (var opened = state) {
                            pool.closeTargetReady(opened.channel());
                            pool.unregisterTargetChannel(state.channel());
                            assertEquals(
                                    Rejection.TARGET_CHANNEL_NOT_REGISTERED,
                                    pool.tryAcquireTarget(state.channel(), 1).rejection());
                            broker.closeSourceWriter();
                        }
                    }
                } finally {
                    if (owner != null) {
                        assertTrue(leases.release(owner));
                    }
                }
            }
        }
    }
}
