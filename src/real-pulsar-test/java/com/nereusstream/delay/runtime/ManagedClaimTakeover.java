package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.protocol.CapacityDimension.ACTIVE_MESSAGES;
import static com.nereusstream.delay.protocol.CapacityDimension.INFLIGHT_BYTES;
import static com.nereusstream.delay.protocol.CapacityDimension.INFLIGHT_MESSAGES;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.connect;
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
import com.nereusstream.delay.adapter.DestinationPhysicalAdmission;
import com.nereusstream.delay.ownership.ClaimTakeoverTestBridge;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.ownership.SourceReplayMutation;
import com.nereusstream.delay.ownership.TargetWorkerOwnerActivation;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.DeliveryCapabilitySemantic;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.RecoveryInstallPhase;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetHeadRef;
import com.nereusstream.delay.protocol.TargetQuotaClaimCharge;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import com.nereusstream.delay.transport.TargetBaselinePulsarBroker;
import com.nereusstream.delay.transport.TargetManagedPulsarJournal;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** An exclusive Source writer exits after durable Claim, without preparing an Admission or opening a sender. */
final class ManagedClaimTakeover {
    private static final TargetCheckpointRootVerifier.LedgerAuditLimits LEDGER =
            new TargetCheckpointRootVerifier.LedgerAuditLimits(8192, 32L << 20, 32_768, 64L << 20);
    private static final TargetStoreBackend.WriteLimits WRITES = new TargetStoreBackend.WriteLimits(128, 4 << 20);

    private ManagedClaimTakeover() {}

    static void verify(
            ShardStoreConfig config,
            TargetBaselineKafkaBroker source,
            TargetBaselinePulsarBroker target,
            TargetManagedPulsarJournal resource,
            ArtifactGenerationSet artifacts,
            DeliveryCapabilitySemantic capability,
            String endpoint,
            String namespace,
            String prefix)
            throws Exception {
        final var original = new AtomicReference<OwnerLease>();
        final TargetBaselinePublicationFixture history;
        final TargetClaimRecord claim;
        final byte[] charge;
        final TargetMessageRecord claimed;
        final long retention = capability.minimumEvidenceRetentionMs();
        try (var session = connect(endpoint, namespace, "claim-original", prefix)) {
            final var leases = new OxiaOwnerLeaseStore(session.backend());
            try (var state = TargetManagedPulsarRecoveryRealTest.openOriginal(
                    config, source, target, artifacts, capability, leases, session.sessionIdentity(), original)) {
                history = state;
                final var lease = original.get();
                resource.requireResolutionRetention(retention);
                try (var journal = resource.open(() -> requireCurrent(leases, lease))) {
                    assertEquals(0, journal.replayedRecords());
                    claim = claim(state, target, leases, lease, state.store(), state.backend(), state.owner(), 0x95);
                    claimed = state.message();
                    claim.requireCurrent(claimed);
                    assertNull(state.admission());
                    assertNull(state.outcome());
                    final var store = state.store();
                    charge = store.get(ColumnFamily.META, claim.chargeKey());
                    requireClaim(store, claim, charge);
                    requireUsage(
                            state.backend(), state, leaseGuard(leases, lease, store, true), 1, claim.executionBytes());
                    source.requireOriginal(state.schedule(), state.scheduleSource());
                    source.closeSourceWriter();
                    requireCurrent(leases, lease);
                }
            } finally {
                if (original.get() != null) {
                    assertTrue(leases.release(original.get()));
                }
            }
        }
        assertTrue(history.store().isClosed());
        target.requireUnpublished();
        final var anchor = history.controlInputs().getLast();
        final var cut = (KafkaSourcePosition) anchor.source();
        final var shard = cut.shardId();
        assertEquals(4, cut.offset());
        assertEquals(cut, claim.creation().source());
        try (var session = connect(endpoint, namespace, "claim-successor", prefix);
                var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var store = ShardStore.openTarget(config, shard, resources)) {
            final var leases = new OxiaOwnerLeaseStore(session.backend());
            assertTrue(leases.current(shard).isEmpty());
            assertFalse(Arrays.equals(original.get().sessionIdentity(), session.sessionIdentity()));
            assertEquals(
                    RecoveryInstallPhase.OPEN,
                    store.recoveryMetadata().installState().phase());
            assertArrayEquals(claim.storeIncarnation(), store.metadata().storeIncarnation());
            assertEquals(cut, store.appliedShardLogPosition());
            assertEquals(claim.creation().sequence(), store.shardMutationSequence());
            final var barrier = source.requireOriginalAndCaptureBarrier(anchor.image(), cut);
            assertEquals(cut.offset() + 1, barrier.exclusiveOffset());
            final var fetched =
                    (SourceReplayMutation) source.fetchSourceAfterWriterExit(cut.offset(), barrier.exclusiveOffset());
            assertEquals(cut, fetched.position());
            assertArrayEquals(anchor.image().encodeFrame(), fetched.mutation().encodeFrame());
            final var assignment = new SourceAssignment(shard, bytes(32, 0xa8), 2, barrier);
            final var acquired = leases.acquire(
                            assignment,
                            "claim-successor",
                            session.sessionIdentity(),
                            System.currentTimeMillis(),
                            120_000)
                    .orElseThrow();
            assertEquals(original.get().ownerEpoch() + 1, acquired.ownerEpoch());
            final var before = TargetStoreBootstrap.reopen(
                    store,
                    history.fixture().scope,
                    WRITES,
                    budget(),
                    (m, s) -> leaseGuard(leases, acquired, store, false),
                    LEDGER);
            final var active = TargetWorkerOwnerActivation.activate(
                    before, store, assignment, acquired, leases, System::currentTimeMillis);
            try {
                assertEquals(active.ownerEpoch(), store.runtimeMetadata().lastOpenedOwnerEpoch());
                assertThrows(IllegalStateException.class, () -> store.withReadView(before.view(), () -> null));
                final var audited = TargetStoreBootstrap.reopenForRecovery(
                        store,
                        history.fixture().scope,
                        WRITES,
                        budget(),
                        (m, s) -> leaseGuard(leases, active, store, true),
                        LEDGER,
                        null);
                requireClaim(store, claim, charge);
                requireUsage(
                        audited.backend(), history, leaseGuard(leases, active, store, true), 1, claim.executionBytes());
                resource.requireResolutionRetention(retention);
                try (var journal = resource.open(() -> requireCurrent(leases, active));
                        var owner = leaseGuard(leases, active, store, true)) {
                    assertEquals(0, journal.replayedRecords());
                    final var actual = journal.journal();
                    final var attempt = SystemMutation.computePublishAttemptLogicalIdentity(
                            claim.claimId(),
                            claimed.locator().messageId(),
                            Integer.toUnsignedLong(claimed.locator().generation()),
                            Integer.toUnsignedLong(claim.work().candidateAttemptNo()));
                    final var absence = actual.readTargetAttemptAbsence(shard, attempt);
                    final var completed = ClaimTakeoverTestBridge.revoke(
                            store,
                            audited,
                            assignment,
                            identity(active, 0xbd, claim.owner().deploymentId()),
                            active,
                            leases,
                            actual,
                            () -> {
                                assertFalse(Thread.holdsLock(store), "full Source authority entered the Store monitor");
                                requireCurrent(leases, active);
                                try {
                                    assertEquals(barrier, source.requireOriginalAndCaptureBarrier(anchor.image(), cut));
                                    resource.requireResolutionRetention(retention);
                                } catch (Exception unavailable) {
                                    throw new IllegalStateException(
                                            "Claim takeover lost its original history", unavailable);
                                }
                                owner.requireCurrent();
                            },
                            owner::requireCurrent,
                            resource::requireOpen,
                            TargetProtocolStoreTestFixture::budget,
                            LEDGER);
                    absence.requireCurrent();
                    assertTrue(actual.targetMapping(attempt).isEmpty());
                    assertNull(store.get(
                            ColumnFamily.META,
                            Bytes.concat(
                                    new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT},
                                    attempt)));
                    assertNull(store.get(ColumnFamily.INFLIGHT, claim.key()));
                    assertNull(store.get(ColumnFamily.META, claim.chargeKey()));
                    final var restored = TargetBaselinePublicationFixture.message(store, history.schedule());
                    assertEquals(
                            CurrentSendWorkKind.TIMELINE, restored.runtime().currentWorkKind());
                    assertArrayEquals(claim.revoked(claimed).canonicalBytes(), restored.canonicalBytes());
                    assertEquals(
                            claimed.runtime().runtimeRevision() + 1,
                            restored.runtime().runtimeRevision());
                    assertEquals(0, restored.runtime().admissionsUsed());
                    assertTrue(restored.runtime().attemptObligations().isEmpty());
                    final var reads =
                            (TargetStoreBackend.ReadAuthority) (m, s) -> leaseGuard(leases, active, store, true);
                    final var head = head(completed.backend(), history, reads);
                    assertEquals(claim.selected(), head);
                    final var cost = new TargetHeadCostProbe(completed.backend(), history.fixture().scope, 1)
                            .probe(budget(), head, reads);
                    assertEquals(claim.executionBytes(), cost.executionBytes());
                    final var after =
                            completed.backend().guardedRead(budget(), reader -> reader.auditLedger(LEDGER), reads);
                    assertTrue(after.admissions().isEmpty());
                    assertTrue(after.outcomeResults().isEmpty());
                    assertEquals(
                            claim.creation().localClaimOrdinal() + 1,
                            after.root().aggregate().mutation().localClaimOrdinal());
                    requireUsage(completed.backend(), history, leaseGuard(leases, active, store, true), 0, 0);
                    assertEquals(cut, store.appliedShardLogPosition());
                    assertEquals(claim.creation().sequence(), store.shardMutationSequence());
                    store.withReadView(completed.view(), () -> null);
                }
                requireCurrent(leases, active);
                resource.requireResolutionRetention(retention);
                assertEquals(barrier, source.requireOriginalAndCaptureBarrier(anchor.image(), cut));
                target.requireUnpublished();
                System.out.printf(
                        "Managed Claim Owner %d->%d, K1 cut=%d LSO=%d, P1 Journal rows=0, "
                                + "revoke=1, inflight=%d->0, Admission=0, business topic messages=0%n",
                        original.get().ownerEpoch(),
                        active.ownerEpoch(),
                        cut.offset(),
                        barrier.exclusiveOffset(),
                        claim.executionBytes());
            } finally {
                assertTrue(leases.release(active));
            }
        }
    }

    private static void requireClaim(ShardStore store, TargetClaimRecord claim, byte[] charge) {
        assertArrayEquals(
                claim.canonicalBytes(),
                TargetValueEnvelope.decode(store.get(ColumnFamily.INFLIGHT, claim.key()), TargetClaimRecord.VALUE_TYPE)
                        .payload());
        assertArrayEquals(charge, store.get(ColumnFamily.META, claim.chargeKey()));
        claim.requireCharge(
                TargetQuotaClaimCharge.decode(TargetValueEnvelope.decode(charge, TargetQuotaClaimCharge.VALUE_TYPE)
                        .payload()));
        assertNull(store.get(ColumnFamily.TIMELINE, claim.selected().key()));
    }

    private static TargetHeadRef head(
            TargetStoreBackend backend,
            TargetBaselinePublicationFixture history,
            TargetStoreBackend.ReadAuthority reads) {
        final var channel = history.channel();
        final var queue = new TargetQueueSnapshotReader(backend, 1)
                .readTarget(budget(), channel.context().target(), reads)
                .orElseThrow()
                .queue();
        channel.requireNewWorkProjection(queue, 1);
        return queue.domains().get(channel.context().domain().slot()).ordinaryHead();
    }

    static TargetClaimRecord claim(
            TargetBaselinePublicationFixture state,
            TargetBaselinePulsarBroker target,
            OxiaOwnerLeaseStore leases,
            OwnerLease owner,
            ShardStore store,
            TargetStoreBackend backend,
            com.nereusstream.delay.protocol.OwnerIdentity claimant,
            int operation)
            throws Exception {
        assertTrue(owner.matchesTargetPublishOwner(claimant));
        final TargetStoreBackend.ReadAuthority reads = (m, s) -> leaseGuard(leases, owner, store, true);
        final var cost = new TargetHeadCostProbe(backend, state.fixture().scope, 1)
                .probe(budget(), head(backend, state, reads), reads);
        final long wait = cost.deliverAtEpochMs() - System.currentTimeMillis();
        assertTrue(wait <= 5000);
        if (wait > 0) {
            TimeUnit.MILLISECONDS.sleep(wait);
        }
        final var physical = new DestinationPhysicalAdmission(1, 1 << 20);
        physical.registerTargetCluster(target.resource().authenticatedClusterId(), 1, 1 << 20);
        physical.registerTargetChannel(new DestinationPhysicalAdmission.TargetChannelSpec(
                state.channel(), target.target(), 1, 1 << 20, 1, 1 << 20));
        physical.openTargetReady(state.channel());
        try {
            final var admission = physical.tryAcquireTarget(state.channel(), cost.executionBytes());
            assertTrue(admission.granted());
            try (var permit = admission.reservation();
                    var held = leaseGuard(leases, owner, store, true)) {
                final var claims = new TargetClaimStore(
                        backend, state.fixture().scope, state.fixture().lineage, 1, (kind, delta) -> {
                            held.requireCurrent();
                            assertEquals(TargetQuotaDelta.LocalClaimKind.CLAIM, kind);
                        });
                final long now = System.currentTimeMillis();
                final var prepared = claims.prepareClaim(
                        budget(),
                        cost.head(),
                        claimant,
                        now,
                        now + 30_000,
                        cost.executionBytes(),
                        bytes(32, operation));
                claims.commit(prepared, (m, s, mutation) -> new TargetStoreBackend.CommitGuard() {
                    public void requireCurrent() {
                        held.requireCurrent();
                        assertEquals(DestinationPhysicalAdmission.ReservationState.IN_FLIGHT, permit.state());
                        assertTrue(System.currentTimeMillis() < prepared.claim().deadlineEpochMs());
                    }

                    public void close() {}
                });
                return prepared.claim();
            }
        } finally {
            assertEquals(0, physical.workerSnapshot().activeRequests());
            physical.closeTargetReady(state.channel());
            physical.unregisterTargetChannel(state.channel());
        }
    }

    private static void requireUsage(
            TargetStoreBackend backend,
            TargetBaselinePublicationFixture history,
            TargetStoreBackend.CommitGuard held,
            long count,
            long bytes) {
        backend.guardedRead(
                budget(),
                reader -> {
                    final var aggregate = reader.aggregate();
                    final var total = reader.total(history.fixture()
                            .scope
                            .forTarget(history.channel().context().target()));
                    total.requireAggregate(aggregate);
                    for (var usage : List.of(aggregate.usage(), total.usage())) {
                        assertEquals(1, usage.resources().amount(ACTIVE_MESSAGES));
                        assertEquals(count, usage.resources().amount(INFLIGHT_MESSAGES));
                        assertEquals(bytes, usage.resources().amount(INFLIGHT_BYTES));
                    }
                    return Boolean.TRUE;
                },
                (m, s) -> held);
    }
}
