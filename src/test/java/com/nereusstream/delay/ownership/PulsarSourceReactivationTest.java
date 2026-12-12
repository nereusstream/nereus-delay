package com.nereusstream.delay.ownership;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.protocol.ActivationBarrier;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.IngressCredentialBindingRef;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.PublishAdmissionBody;
import com.nereusstream.delay.protocol.PulsarActivationBarrier;
import com.nereusstream.delay.protocol.PulsarBrokerResourceIdentity;
import com.nereusstream.delay.protocol.PulsarIngressRouteResource;
import com.nereusstream.delay.protocol.PulsarPhysicalPartitionIdentity;
import com.nereusstream.delay.protocol.QuotaGrantRef;
import com.nereusstream.delay.protocol.RouteIncarnation;
import com.nereusstream.delay.protocol.RouteLifecycle;
import com.nereusstream.delay.protocol.RoutePartitionPolicy;
import com.nereusstream.delay.protocol.RouteSnapshot;
import com.nereusstream.delay.protocol.RoutingHashVersion;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.route.RouteSnapshotProvider;
import com.nereusstream.delay.semantic.AuthenticatedTenantContext;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class PulsarSourceReactivationTest {
    private static final long NOW = 1_000;
    private static final byte[] RESOURCE = bytes(32, 10);
    private static final byte[] ATTESTATION = bytes(32, 20);
    private static final byte[] ROUTE_DIGEST_SEED = bytes(32, 30);
    private static final AuthenticatedTenantContext TENANT =
            new AuthenticatedTenantContext(bytes(32, 40), bytes(32, 50), bytes(32, 60));

    @Test
    void successorCanonicalBytesBindNewGenerationAndImmutableCursor() {
        final RouteIncarnation incarnation = new RouteIncarnation(bytes(16, 1));
        final ShardId shard = new ShardId(incarnation, 0);
        final SourceAssignment previous = assignment(shard, bytes(32, 70), 1, 11);
        final SourceAssignment successor = assignment(shard, bytes(32, 71), 2, 12);
        final PulsarSourceReactivation transition =
                new PulsarSourceReactivation(ROUTE_DIGEST_SEED, previous, successor);

        assertEquals(transition, PulsarSourceReactivation.decode(transition.canonicalBytes()));
        assertArrayEquals(ROUTE_DIGEST_SEED, transition.routeSnapshotDigest());
        assertEquals(11, transition.previousBarrier().guardedSourceConnectionGeneration());
        assertEquals(12, transition.successorBarrier().guardedSourceConnectionGeneration());

        assertThrows(
                IllegalArgumentException.class,
                () -> new PulsarSourceReactivation(
                        ROUTE_DIGEST_SEED, previous, assignment(shard, bytes(32, 72), 2, 11)));
        assertThrows(
                IllegalArgumentException.class,
                () -> new PulsarSourceReactivation(
                        ROUTE_DIGEST_SEED,
                        previous,
                        assignment(
                                shard,
                                bytes(32, 73),
                                2,
                                12,
                                new PulsarActivationBarrier(
                                        shard,
                                        bytes(32, 99),
                                        "persistent://public/default/source-partition-0",
                                        10,
                                        20,
                                        0,
                                        1,
                                        12,
                                        ATTESTATION,
                                        false))));
        assertThrows(
                IllegalArgumentException.class,
                () -> new PulsarSourceReactivation(
                        ROUTE_DIGEST_SEED, previous, assignment(shard, bytes(32, 74), 1, 12)));
    }

    @Test
    void coordinatorFencesQuiescesPublishesAndAcquiresOnlyTheSuccessor() {
        final RouteIncarnation incarnation = new RouteIncarnation(bytes(16, 2));
        final ShardId shard = new ShardId(incarnation, 0);
        final SourceAssignment previous = assignment(shard, bytes(32, 80), 1, 21);
        final RouteSnapshot route = route(incarnation, previous, 1);
        final WorkerAssignment previousWorker =
                new WorkerAssignment("worker-a", previous, 1, bytes(32, 90), route.snapshotDigest());
        final var barrier = (PulsarActivationBarrier)
                assignment(shard, bytes(32, 81), 2, 22).activationBarrier();
        final var successorWorker =
                TargetWorkerSourceStartup.PulsarPreparation.successorAssignment(previousWorker, barrier);
        final var successor = successorWorker.sourceAssignment();
        assertEquals(SourceAssignment.ID_LENGTH, successor.assignmentId().length);
        assertEquals(2, successor.assignmentEpoch());
        final PulsarSourceReactivation transition =
                new PulsarSourceReactivation(route.snapshotDigest(), previous, successor);
        final InMemoryWorkerAssignmentAuthority assignments = new InMemoryWorkerAssignmentAuthority();
        final WorkerAssignmentAuthority.Publication previousPublication = assignments.publish(previousWorker, 0);
        final InMemoryOwnerLeaseStore backend = new InMemoryOwnerLeaseStore();
        final OxiaOwnerLeaseStore owners = new OxiaOwnerLeaseStore(backend);
        final byte[] session = bytes(32, 100);
        OwnerLease lease =
                owners.acquire(previous, "worker-a", session, NOW, 10_000).orElseThrow();
        lease = owners.transition(lease, ShardLifecycleState.CATCHING_UP).orElseThrow();
        lease = owners.transition(lease, ShardLifecycleState.ACTIVE_FOR_COMMANDS)
                .orElseThrow();
        final RouteSnapshotProvider routeProvider = provider(route);
        final PulsarSourceReactivationCoordinator coordinator =
                new PulsarSourceReactivationCoordinator(routeProvider, assignments, owners);

        final PulsarSourceReactivationCoordinator.FencedPlan plan =
                coordinator.fenceForReactivation(TENANT, previousPublication, lease, transition, NOW);
        assertEquals(
                ShardLifecycleState.FENCED, owners.current(shard).orElseThrow().state());
        assertEquals(previousPublication, assignments.current(shard).orElseThrow());

        final AtomicBoolean quiesced = new AtomicBoolean();
        final WorkerAssignmentAuthority.Publication published =
                coordinator.publishSuccessor(plan, successorWorker, () -> {
                    assertEquals(
                            ShardLifecycleState.FENCED,
                            owners.current(shard).orElseThrow().state());
                    assertEquals(previousPublication, assignments.current(shard).orElseThrow());
                    quiesced.set(true);
                });
        assertTrue(quiesced.get());
        assertEquals(2, published.revision());
        assertTrue(published.assignment().sameIdentity(successorWorker));
        assertTrue(owners.current(shard).isEmpty());

        final OwnerLease successorLease =
                coordinator.acquireSuccessor(plan, published, "worker-a", bytes(32, 101), NOW, 10_000);
        assertEquals(ShardLifecycleState.ACQUIRING, successorLease.state());
        assertArrayEquals(successor.assignmentId(), successorLease.sourceAssignmentId());
        assertEquals(successor.assignmentEpoch(), successorLease.sourceAssignmentEpoch());
    }

    @Test
    void coordinatorLeavesFencedOldStateWhenQuiescenceProofFails() {
        final RouteIncarnation incarnation = new RouteIncarnation(bytes(16, 3));
        final ShardId shard = new ShardId(incarnation, 0);
        final SourceAssignment previous = assignment(shard, bytes(32, 110), 1, 31);
        final SourceAssignment successor = assignment(shard, bytes(32, 111), 2, 32);
        final RouteSnapshot route = route(incarnation, previous, 1);
        final PulsarSourceReactivation transition =
                new PulsarSourceReactivation(route.snapshotDigest(), previous, successor);
        final WorkerAssignment oldWorker =
                new WorkerAssignment("worker-b", previous, 1, bytes(32, 112), route.snapshotDigest());
        final WorkerAssignment newWorker =
                new WorkerAssignment("worker-b", successor, 2, bytes(32, 112), route.snapshotDigest());
        final InMemoryWorkerAssignmentAuthority assignments = new InMemoryWorkerAssignmentAuthority();
        final WorkerAssignmentAuthority.Publication publication = assignments.publish(oldWorker, 0);
        final OxiaOwnerLeaseStore owners = new OxiaOwnerLeaseStore(new InMemoryOwnerLeaseStore());
        OwnerLease lease = owners.acquire(previous, "worker-b", bytes(32, 113), NOW, 10_000)
                .orElseThrow();
        lease = owners.transition(lease, ShardLifecycleState.CATCHING_UP).orElseThrow();
        lease = owners.transition(lease, ShardLifecycleState.ACTIVE_FOR_COMMANDS)
                .orElseThrow();
        final PulsarSourceReactivationCoordinator coordinator =
                new PulsarSourceReactivationCoordinator(provider(route), assignments, owners);
        final PulsarSourceReactivationCoordinator.FencedPlan plan =
                coordinator.fenceForReactivation(TENANT, publication, lease, transition, NOW);

        assertThrows(
                IllegalStateException.class,
                () -> coordinator.publishSuccessor(plan, newWorker, () -> {
                    throw new IllegalStateException("old callback still in flight");
                }));
        assertEquals(
                ShardLifecycleState.FENCED, owners.current(shard).orElseThrow().state());
        assertEquals(publication, assignments.current(shard).orElseThrow());
        assertFalse(owners.current(shard).orElseThrow().state() == ShardLifecycleState.ACTIVE_FOR_COMMANDS);
    }

    private static SourceAssignment assignment(
            final ShardId shard, final byte[] assignmentId, final long epoch, final long generation) {
        return assignment(shard, assignmentId, epoch, generation, barrier(shard, generation));
    }

    static PulsarActivationBarrier barrier(ShardId shard, long generation) {
        return new PulsarActivationBarrier(
                shard,
                RESOURCE,
                "persistent://public/default/source-partition-0",
                10,
                20,
                0,
                1,
                generation,
                ATTESTATION,
                false);
    }

    private static SourceAssignment assignment(
            final ShardId shard,
            final byte[] assignmentId,
            final long epoch,
            final long generation,
            final PulsarActivationBarrier barrier) {
        return new SourceAssignment(shard, assignmentId, epoch, barrier);
    }

    static RouteSnapshotProvider provider(final RouteSnapshot route) {
        return new RouteSnapshotProvider() {
            @Override
            public RouteSnapshot activeForNewSchedule(
                    final AuthenticatedTenantContext context,
                    final com.nereusstream.delay.semantic.RouteSelectionHint hint) {
                return route;
            }

            @Override
            public RouteSnapshot exact(final RouteIncarnation incarnation, final AuthenticatedTenantContext context) {
                return route.routeIncarnation().equals(incarnation) ? route : null;
            }

            @Override
            public long publishedRevision() {
                return 1;
            }
        };
    }

    private static RouteSnapshot route(
            final RouteIncarnation incarnation, final SourceAssignment previous, final long controlVersion) {
        return route(
                incarnation,
                (PulsarActivationBarrier) previous.activationBarrier(),
                controlVersion,
                TENANT.tenantRoutingScope(),
                NOW);
    }

    static RouteSnapshot route(
            RouteIncarnation incarnation,
            PulsarActivationBarrier barrier,
            long controlVersion,
            byte[] tenantRoutingScope,
            long now) {
        try {
            final KeyPair keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            final BrokerResourceIdentity resource = BrokerResourceIdentity.pulsar(
                    new PulsarBrokerResourceIdentity("standalone", RESOURCE, barrier.physicalTopic(), 7));
            final PulsarIngressRouteResource ingress = new PulsarIngressRouteResource(
                    "standalone",
                    "persistent://public/default/source",
                    List.of(new PulsarPhysicalPartitionIdentity(0, barrier.physicalTopic(), RESOURCE, 7)));
            final long from = Math.max(0, now - 100);
            final ActivationBarrier routeBarrier = ActivationBarrier.pulsar(
                    resource,
                    0,
                    barrier.ledgerId(),
                    barrier.entryId(),
                    barrier.normalizedLastBatchIndex(),
                    barrier.batchSize(),
                    barrier.guardedSourceConnectionGeneration(),
                    barrier.resourceGuardAttestationDigest());
            final var signed = RouteSnapshot.create(
                    incarnation,
                    TENANT.authenticatedTenantScopeHash(),
                    tenantRoutingScope,
                    RouteLifecycle.ACTIVE_FOR_NEW,
                    now + 500,
                    ingress,
                    RoutingHashVersion.ROUTING_HASH,
                    new ProtocolTuple(1, 1, ProtocolTuple.CLIENT_COMMAND, 1, 1),
                    controlVersion,
                    List.of(new RoutePartitionPolicy(
                            0,
                            routeBarrier,
                            zeroQuota(),
                            barrier.guardedSourceConnectionGeneration(),
                            barrier.resourceGuardAttestationDigest())),
                    100,
                    200,
                    1_024,
                    2_048,
                    10,
                    4_096,
                    100,
                    from,
                    now + 2_000,
                    new IngressCredentialBindingRef(bytes(32, 120), 1, bytes(32, 121), bytes(32, 122), bytes(32, 123)),
                    bytes(32, 124),
                    new TrustedUtcIntervalEvidence(
                            from,
                            from + 1,
                            TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                            bytes(8, 125),
                            1,
                            2,
                            3,
                            bytes(32, 126),
                            0,
                            null),
                    1,
                    keys.getPrivate());
            final var verified = RouteSnapshot.decode(signed.canonicalBytes(), keys.getPublic());
            verified.requireUsableForNewSchedule(TENANT.authenticatedTenantScopeHash(), tenantRoutingScope, now);
            return verified;
        } catch (Exception failure) {
            throw new IllegalStateException("cannot create Pulsar reactivation Route fixture", failure);
        }
    }

    private static QuotaGrantRef zeroQuota() {
        return new QuotaGrantRef(
                bytes(32, 127),
                1,
                new PublishAdmissionBody.ChargeVector(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0));
    }

    private static byte[] bytes(final int length, final int seed) {
        final byte[] value = new byte[length];
        for (int index = 0; index < length; index++) {
            value[index] = (byte) (seed + index);
        }
        return value;
    }
}
