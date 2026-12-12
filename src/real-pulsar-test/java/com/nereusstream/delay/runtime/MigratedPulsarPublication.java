package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.leaseGuard;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.BoundedDestinationPublishAdapter;
import com.nereusstream.delay.adapter.DestinationPhysicalAdmission;
import com.nereusstream.delay.adapter.PulsarAttemptJournal;
import com.nereusstream.delay.adapter.PulsarPreparedRecordFactory;
import com.nereusstream.delay.adapter.TargetOrdinaryPublishRequest;
import com.nereusstream.delay.ownership.CheckpointHistoryTestBridge;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.OxiaSyncOwnerLeaseBackend;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.ownership.TargetPublishOutcomeMutationFactory;
import com.nereusstream.delay.ownership.TargetPulsarPublishExecutor;
import com.nereusstream.delay.ownership.TargetWorkerOwnerActivation;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.DeliveryCapabilitySemantic;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PayloadForPublish;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.ResolvedPayload;
import com.nereusstream.delay.protocol.RetryPolicySemantic;
import com.nereusstream.delay.protocol.RouteIncarnation;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetMigrationPlan;
import com.nereusstream.delay.protocol.TargetPublishAdmissionBody;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.protocol.TargetQuotaPayloadOwner;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.TargetCheckpointDependencies.AdmissionImage;
import com.nereusstream.delay.store.TargetCheckpointDependencies.OutcomeImage;
import com.nereusstream.delay.store.TargetCheckpointOutcomeAuthority;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetMigrationColdRecoveryRealKafkaTest;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.transport.TargetBaselinePulsarBroker;
import com.nereusstream.delay.transport.TargetManagedPulsarJournal;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

/** One migrated OBJECT, one P1 send, and an independently authorized Journal resolution under a new Owner. */
final class MigratedPulsarPublication extends TargetMigrationColdRecoveryRealKafkaTest.ManagedLog {
    private final TargetBaselinePulsarBroker target;
    private final TargetManagedPulsarJournal journal;
    private final DeliveryCapabilitySemantic capability;
    private final String prefix = "migrated-pulsar/" + UUID.randomUUID();
    private final AtomicInteger sends = new AtomicInteger();
    private OxiaSyncOwnerLeaseBackend.ClientHandle session;
    private OxiaOwnerLeaseStore leases;
    private OwnerLease active;
    private SourceAssignment assignment;
    private com.nereusstream.delay.protocol.OwnerIdentity recoveryOwner;
    private TargetCheckpointOutcomeAuthority.Originals originals;

    @Override
    public TargetCheckpointOutcomeAuthority.Originals originals() {
        return originals;
    }

    @Override
    public TargetStoreBootstrap.RecoveryHistory recoveryHistory(
            ShardStore store,
            com.nereusstream.delay.store.TargetCheckpointDependencies prior,
            TargetStoreBackend.CommitGuard ownerGuard) {
        requireOwner();
        final var held = CheckpointHistoryTestBridge.migratedHistory(
                store,
                assignment,
                active,
                recoveryOwner,
                prior.root(),
                TargetRootCheckpointIntegrationTest.SEMANTIC,
                budget(),
                () -> {
                    assertFalse(Thread.holdsLock(store));
                    ownerGuard.requireCurrent();
                    journal.requireOpen();
                },
                () -> ManagedPulsarCheckpoint.loadHistory(originals, prior));
        assertEquals(2, held.originals().outcomes().size());
        assertEquals(1, sends.get());
        requireOwner();
        return held;
    }

    @Override
    public TargetStoreBackend.CommitGuard ownerGuard(ShardStore store) {
        return leaseGuard(leases, active, store, true);
    }

    static void run(Path directory) throws Exception {
        TargetBaselinePublicationRealKafkaTest.requireSdk();
        TargetBaselinePulsarPublicationRealTest.requirePulsarSdk();
        final var shard = new ShardId(RouteIncarnation.random(), 3);
        final var url = required("pulsarServiceUrl");
        final var admin = required("pulsarAdminUrl");
        final var topic = required("pulsarTargetTopic");
        try (var target = new TargetBaselinePulsarBroker(url, admin, topic);
                var journal = new TargetManagedPulsarJournal(url, admin, topic + "-journal", shard)) {
            target.enableManagedDedup();
            final var capability = TargetManagedPulsarCompletionRealTest.managedCapability(
                    journal.brokerResource(),
                    journal.resource().partition(),
                    TargetBaselinePublicationRealKafkaTest.artifacts());
            journal.configureResolutionRetention(capability.minimumEvidenceRetentionMs());
            try (var execution = new MigratedPulsarPublication(shard, target, journal, capability)) {
                try {
                    execution.migrate(directory);
                    assertEquals(1, execution.sends.get());
                } finally {
                    execution.releaseOwner();
                }
            }
        }
    }

    private MigratedPulsarPublication(
            ShardId shard,
            TargetBaselinePulsarBroker target,
            TargetManagedPulsarJournal journal,
            DeliveryCapabilitySemantic capability)
            throws Exception {
        super(shard);
        this.target = target;
        this.journal = journal;
        this.capability = capability;
    }

    @Override
    public CanonicalTargetPartition target() {
        return target.target();
    }

    @Override
    public DeliveryCapabilitySemantic capability() {
        return capability;
    }

    @Override
    public OwnerLease acquireOwner(ShardStore store, TargetMigrationPlan plan, SystemMutation anchor) throws Exception {
        final var at = (KafkaSourcePosition) store.appliedShardLogPosition();
        final var barrier = broker.requireOriginalAndCaptureBarrier(anchor, at);
        assertEquals(at.offset() + 1, barrier.exclusiveOffset());
        final boolean first = anchor.type() != SystemMutationType.TARGET_PUBLISH_ADMISSION;
        final String name = first ? "before-handoff" : "after-handoff";
        assignment = new SourceAssignment(shard(), Bytes.sha256(Bytes.utf8(prefix + name)), first ? 1 : 2, barrier);
        session = TargetNativeRecoveryRealKafkaTest.connect(
                System.getenv("NEREUS_DELAY_OXIA_ENDPOINT"),
                System.getenv("NEREUS_DELAY_OXIA_NAMESPACE"),
                name,
                prefix);
        leases = new OxiaOwnerLeaseStore(session.backend());
        assertTrue(leases.current(shard()).isEmpty());
        final var acquired = leases.acquire(
                        assignment, name, session.sessionIdentity(), System.currentTimeMillis(), 120_000)
                .orElseThrow();
        final var root = TargetStoreBootstrap.reopen(
                store,
                plan.scope(),
                new TargetStoreBackend.WriteLimits(128, 4 << 20),
                budget(),
                (metadata, scope) -> leaseGuard(leases, acquired, store, false),
                new TargetCheckpointRootVerifier.LedgerAuditLimits(8192, 32L << 20, 32_768, 64L << 20));
        active = TargetWorkerOwnerActivation.activate(
                root, store, assignment, acquired, leases, System::currentTimeMillis);
        return active;
    }

    @Override
    public void requireOwner() {
        TargetNativeRecoveryRealKafkaTest.requireCurrent(leases, active);
    }

    @Override
    public void releaseOwner() {
        if (session != null) {
            final var previous = session;
            try (previous) {
                if (active != null) {
                    assertTrue(leases.release(active));
                }
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            } finally {
                session = null;
                active = null;
            }
        }
    }

    @Override
    public SystemMutation publish(
            ShardStore store,
            TargetStoreBackend backend,
            TargetMigrationPlan plan,
            TargetClaimRecord claim,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capabilityProfile,
            Runnable guard,
            BiConsumer<SystemMutation, KafkaSourcePosition> shadow,
            RetryPolicySemantic retry,
            PayloadForPublish payload,
            ResolvedPayload resolved)
            throws Exception {
        final var service = new TargetManagedPulsarRecoveryRealTest.Service(
                AuthorIdentity.service(bytes(16, 0xe3), bytes(16, 0xe4), 1),
                KeyPairGenerator.getInstance("Ed25519").generateKeyPair(),
                System.currentTimeMillis() + 120_000);
        final var firstOwner = active;
        assertTrue(firstOwner.matchesTargetPublishOwner(claim.owner()));
        journal.requireResolutionRetention(capability.minimumEvidenceRetentionMs());
        final var state = MigratedKafkaAdmission.admit(
                broker,
                target(),
                store,
                backend,
                plan.scope(),
                plan.newLineage(),
                claim,
                destination,
                capabilityProfile,
                guard,
                shadow);
        final var admitted = state.currentApplied();
        final var id = admitted.body().publishAttemptId();
        final var key =
                Bytes.concat(new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT}, id);
        final var attempt = TargetQuotaAttemptBudget.decodeForStore(
                key,
                TargetValueEnvelope.decode(store.get(ColumnFamily.META, key), TargetQuotaAttemptBudget.VALUE_TYPE)
                        .payload(),
                shard());
        final var prior = new TargetNativeRecoveryRealKafkaTest.PriorAdmission(
                plan.scope(),
                plan.newLineage(),
                state.keys().getPublic(),
                retry,
                state.admission(),
                state.admissionSource(),
                attempt,
                firstOwner,
                store.metadata().storeIncarnation());
        final var mapping = publishBeforeHandoff(state, payload, resolved, retry, guard);
        assertEquals(prior.source(), store.appliedShardLogPosition());
        assertEquals(1, sends.get());
        guard.run();
        releaseOwner();
        acquireOwner(store, plan, prior.admission());
        assertEquals(firstOwner.ownerEpoch() + 1, active.ownerEpoch());
        assertFalse(java.util.Arrays.equals(active.sessionIdentity(), firstOwner.sessionIdentity()));

        final var hold =
                TargetNativeRecoveryRealKafkaTest.appendRecoveryUnknown(broker, store, backend, prior, leases, active);
        recoveryOwner = hold.authorization().activeOwner();
        shadow.accept(hold.mutation(), hold.source());
        final var outcomes = new TargetPublishOutcomeStore(backend, plan.scope(), plan.newLineage(), 16, 1, 1);
        final TargetStoreBackend.ReadAuthority reads = (metadata, scope) -> leaseGuard(leases, active, store, true);
        final var unknown = outcomes.readPulsarUnknown(budget(), prior.admission(), reads);
        final var owner = backend.guardedRead(
                budget(),
                reader -> TargetPayloadObligationSource.owner(
                        reader,
                        plan.scope(),
                        plan.newLineage(),
                        attempt.locator().messageId()),
                reads);
        assertEquals(TargetQuotaPayloadOwner.Phase.ACTIVE, owner.phase());
        assertTrue(owner.summaryQualified());
        assertEquals(1, owner.unresolvedCount());
        assertEquals(1, unknown.budget().effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        final var settlement = TargetManagedPulsarRecoveryRealTest.resolvePublished(
                broker,
                journal,
                service,
                backend,
                outcomes,
                reads,
                store,
                leases,
                active,
                new TargetManagedPulsarRecoveryRealTest.Abandoned(prior, mapping),
                hold,
                capability.minimumEvidenceRetentionMs(),
                sends,
                true,
                hold.source());
        final var at = (KafkaSourcePosition) store.appliedShardLogPosition();
        final var resolution = settlement.mutation();
        shadow.accept(resolution, at);
        final var settled = backend.guardedRead(
                budget(),
                reader -> TargetPayloadObligationSource.owner(
                        reader,
                        plan.scope(),
                        plan.newLineage(),
                        attempt.locator().messageId()),
                reads);
        assertEquals(0, settled.unresolvedCount());
        assertEquals(TargetQuotaPayloadOwner.Phase.RETAINED, settled.phase());
        assertArrayEquals(owner.payloadSha256(), settled.payloadSha256());
        assertEquals(1, sends.get());
        assertEquals(7, at.offset());
        final var admittedAuthority = state.originalAuthorization();
        originals = new TargetCheckpointOutcomeAuthority.Originals(
                List.of(new AdmissionImage(prior.source(), prior.admission())),
                List.of(new OutcomeImage(hold.source(), hold.mutation()), new OutcomeImage(at, resolution)),
                3,
                4L << 20,
                (input, first) -> requireHistory(input.image(), (KafkaSourcePosition) input.source(), at),
                (scope, author, image, source) -> {
                    assertEquals(prior.scope(), scope);
                    assertEquals(prior.source(), source);
                    assertArrayEquals(prior.admission().encodeFrame(), image.encodeFrame());
                    return admittedAuthority;
                },
                (input, first) -> {
                    requireHistory(input.image(), (KafkaSourcePosition) input.source(), at);
                    if (at.equals(input.source())) {
                        requireJournal(mapping, prior, input.image());
                    }
                },
                (scope, author, image, source) -> {
                    assertEquals(prior.scope(), scope);
                    if (hold.source().equals(source)) {
                        assertArrayEquals(hold.mutation().encodeFrame(), image.encodeFrame());
                        return hold.authorization();
                    }
                    service.requireCurrent(author);
                    assertEquals(at, source);
                    assertArrayEquals(resolution.encodeFrame(), image.encodeFrame());
                    return settlement.authorization();
                });
        System.out.printf(
                "Migrated P1 SEND=%d, Journal sequence=%d, Owner epoch=%d->%d, K1 offsets=%d/%d/%d%n",
                sends.get(),
                mapping.sequenceId(),
                firstOwner.ownerEpoch(),
                active.ownerEpoch(),
                prior.source().offset(),
                hold.source().offset(),
                at.offset());
        return resolution;
    }

    private void requireHistory(SystemMutation image, KafkaSourcePosition at, KafkaSourcePosition cut) {
        requireOwner();
        try {
            assertEquals(
                    cut.offset() + 1,
                    broker.requireOriginalAndCaptureBarrier(image, at).exclusiveOffset());
        } catch (Exception failure) {
            throw new IllegalStateException("original K1 Source history is unavailable", failure);
        }
        requireOwner();
    }

    private void requireJournal(
            PulsarAttemptJournal.Mapping mapping,
            TargetNativeRecoveryRealKafkaTest.PriorAdmission prior,
            SystemMutation resolution) {
        final var body = PublishOutcomeBody.decodeEvidenceResolution(resolution.canonicalBody());
        final var publication = TargetPublishAdmissionBody.decode(
                        prior.admission().canonicalBody())
                .publication();
        try {
            journal.requireResolutionRetention(capability.minimumEvidenceRetentionMs());
            try (var restored = journal.open(this::requireOwner)) {
                assertEquals(3, restored.replayedRecords());
                final var actual = restored.journal();
                final var retained =
                        actual.targetMapping(body.publishAttemptId()).orElseThrow();
                assertArrayEquals(mapping.canonicalBytes(), retained.canonicalBytes());
                assertEquals(PulsarAttemptJournal.AttemptState.PUBLISHED, actual.state(mapping.mappingId()));
                actual.requireTargetPublishedEvidence(
                        retained,
                        publication,
                        prior.source(),
                        body.evidenceCursor(),
                        PublishEvidence.decode(body.evidence()));
            }
            journal.requireResolutionRetention(capability.minimumEvidenceRetentionMs());
        } catch (Exception failure) {
            throw new IllegalStateException("cannot reauthenticate the original PUBLISHED Journal", failure);
        }
        requireOwner();
    }

    private PulsarAttemptJournal.Mapping publishBeforeHandoff(
            MigratedKafkaAdmission state,
            PayloadForPublish payload,
            ResolvedPayload resolved,
            RetryPolicySemantic retry,
            Runnable guard)
            throws Exception {
        final var channel = state.channel();
        final var artifacts = state.artifacts();
        final var admitted = state.currentApplied();
        final var request = TargetOrdinaryPublishRequest.fromApplied(admitted, payload, resolved, artifacts);
        final var physical = new DestinationPhysicalAdmission(1, 1 << 20);
        physical.registerTargetCluster(target.resource().authenticatedClusterId(), 1, 1 << 20);
        physical.registerTargetChannel(
                new DestinationPhysicalAdmission.TargetChannelSpec(channel, target(), 1, 1 << 20, 1, 1 << 20));
        physical.openTargetReady(channel);
        final var handoff = new CompletableFuture<SystemMutation>();
        final var interrupted = new IllegalStateException("stop before the signed Outcome reaches Source");
        try (var io = new ThreadPoolExecutor(
                        1,
                        1,
                        0,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(4),
                        new ThreadPoolExecutor.AbortPolicy());
                var live = journal.open(guard);
                var bounded = new BoundedDestinationPublishAdapter(
                        target.adapter(channel, sends),
                        physical,
                        TargetBaselinePublicationRealKafkaTest.workClasses(),
                        io)) {
            assertEquals(0, live.replayedRecords());
            final var sender = new TargetPulsarPublishExecutor(
                    live.journal(),
                    bounded,
                    artifacts,
                    state::currentApplied,
                    (publication, prepared, generation) -> {
                        guard.run();
                        state.requireCurrent(request);
                        PulsarPreparedRecordFactory.requireTargetBinding(publication, prepared, generation);
                        return null;
                    },
                    (applied, prepared, result) -> {
                        try {
                            admitted.requireSame(applied);
                            target.requireManagedPublished(request, prepared, artifacts, result);
                            return TargetManagedPulsarRecoveryRealTest.publishedContext(
                                    admitted.body(), retry, state.retryUntil());
                        } catch (Exception | AssertionError failure) {
                            handoff.completeExceptionally(failure);
                            throw new IllegalStateException("independent P1 publish read failed", failure);
                        }
                    },
                    new TargetPublishOutcomeMutationFactory(1, state.keys().getPrivate(), at -> guard.run()),
                    image -> {
                        handoff.complete(image);
                        throw interrupted;
                    },
                    io);
            final var submission = sender.submit(payload, resolved);
            final var withheld = handoff.get(60, TimeUnit.SECONDS);
            io.submit(() -> {}).get(10, TimeUnit.SECONDS);
            assertSame(interrupted, submission.failure().orElseThrow());
            assertFalse(submission.handedOff());
            assertTrue(withheld.verifySignature(state.keys().getPublic()));
            final var mapping = live.journal()
                    .targetMapping(admitted.body().publishAttemptId())
                    .orElseThrow();
            assertEquals(
                    PulsarAttemptJournal.AttemptState.PUBLISHED, live.journal().state(mapping.mappingId()));
            return mapping;
        }
    }
}
