package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.assertSystemResult;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.clock;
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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.PulsarAttemptJournal;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.ownership.TargetPublishOutcomeMutationFactory;
import com.nereusstream.delay.ownership.TargetPublishRecoveryMaintenance;
import com.nereusstream.delay.ownership.TargetSourceApplyRuntime;
import com.nereusstream.delay.ownership.TargetWorkerHostTestBridge;
import com.nereusstream.delay.ownership.TargetWorkerOwnerActivation;
import com.nereusstream.delay.ownership.WorkerPublishOutcomeMutationFactory.OutcomeContext;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.EvidenceVerificationStatus;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.PublishEvidenceKind;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.RecoveryInstallPhase;
import com.nereusstream.delay.protocol.RetryJitter;
import com.nereusstream.delay.protocol.RetryPolicySemantic;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetPublishAdmissionBody;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.KeyCodec;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.StoreRuntimeMetadata;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import com.nereusstream.delay.transport.TargetBaselinePulsarBroker;
import com.nereusstream.delay.transport.TargetManagedPulsarJournal;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** One real P1 SEND, an abandoned first Outcome, and independent positive Journal settlement. */
class TargetManagedPulsarRecoveryRealTest {
    private static final TargetStoreBackend.WriteLimits WRITES = new TargetStoreBackend.WriteLimits(128, 4 << 20);

    @TempDir
    Path directory;

    @Test
    @Tag("real-service")
    void resolvesImportedUnknownFromReopenedPublishedJournal() throws Exception {
        MigratedPulsarPublication.run(directory);
    }

    @Test
    @Tag("real-service")
    void successorResolvesUnknownFromReopenedPublishedJournal() throws Exception {
        successor(Scenario.SETTLEMENT);
    }

    @Test
    @Tag("real-service")
    void collectsSettledCheckpointHistoryFromActualSourceCut() throws Exception {
        successor(Scenario.HISTORY);
    }

    @Test
    @Tag("real-service")
    void recoversClaimBeforeAdmissionFromProtectedJournal() throws Exception {
        successor(Scenario.CLAIM);
    }

    @Test
    @Tag("real-service")
    void strictSuccessorKeepsFollowerBlockedUntilJournalSettlement() throws Exception {
        successor(Scenario.STRICT);
    }

    private enum Scenario {
        STRICT,
        SETTLEMENT,
        HISTORY,
        CLAIM
    }

    private void successor(Scenario scenario) throws Exception {
        final boolean historyOnly = scenario == Scenario.HISTORY;
        TargetBaselinePublicationRealKafkaTest.requireSdk();
        TargetBaselinePulsarPublicationRealTest.requirePulsarSdk();
        final String endpoint = System.getenv("NEREUS_DELAY_OXIA_ENDPOINT");
        if (endpoint == null || endpoint.isBlank()) {
            throw new IllegalStateException("real Oxia is required for Managed successor leases");
        }
        final String namespace = System.getenv().getOrDefault("NEREUS_DELAY_OXIA_NAMESPACE", "default");
        final String prefix = "managed-pulsar-successor/" + UUID.randomUUID();
        final var config = ShardStoreConfig.defaults(directory.resolve("open-store"));
        final var shard = new TargetProtocolStoreTestFixture().scope.shard();
        final var artifacts = TargetBaselinePublicationRealKafkaTest.artifacts();
        final var sends = new AtomicInteger();
        final var service = new Service(
                AuthorIdentity.service(bytes(16, 0xe3), bytes(16, 0xe4), 1),
                KeyPairGenerator.getInstance("Ed25519").generateKeyPair(),
                System.currentTimeMillis() + 120_000);
        try (var source = new TargetBaselineKafkaBroker(
                        required("kafkaBootstrap"), required("kafkaSourceTopic"), required("kafkaTargetTopic"), shard);
                var target = new TargetBaselinePulsarBroker(
                        required("pulsarServiceUrl"), required("pulsarAdminUrl"), required("pulsarTargetTopic"));
                var journal = new TargetManagedPulsarJournal(
                        required("pulsarServiceUrl"),
                        required("pulsarAdminUrl"),
                        required("pulsarTargetTopic") + "-journal",
                        shard)) {
            target.enableManagedDedup();
            final var capability = TargetManagedPulsarCompletionRealTest.managedCapability(
                    journal.brokerResource(), journal.resource().partition(), artifacts);
            journal.configureResolutionRetention(capability.minimumEvidenceRetentionMs());
            if (scenario == Scenario.CLAIM) {
                ManagedClaimTakeover.verify(
                        config, source, target, journal, artifacts, capability, endpoint, namespace, prefix);
                return;
            }
            final var strict = scenario == Scenario.STRICT ? new StrictManagedPulsarRecovery(source, target) : null;
            final FirstOwner originalHistory;
            try (var original = connect(endpoint, namespace, "managed-original", prefix)) {
                originalHistory = publishAndExit(
                        config,
                        source,
                        target,
                        journal,
                        artifacts,
                        capability,
                        new OxiaOwnerLeaseStore(original.backend()),
                        original.sessionIdentity(),
                        sends,
                        strict);
            }
            final var old = originalHistory.attempt();
            try (var successor = connect(endpoint, namespace, "managed-successor", prefix);
                    var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                    var store = ShardStore.openTarget(config, shard, resources)) {
                final var leases = new OxiaOwnerLeaseStore(successor.backend());
                assertTrue(leases.current(shard).isEmpty());
                assertFalse(
                        java.util.Arrays.equals(old.prior().lease().sessionIdentity(), successor.sessionIdentity()));
                assertEquals(
                        RecoveryInstallPhase.OPEN,
                        store.recoveryMetadata().installState().phase());
                assertEquals(old.prior().source(), store.appliedShardLogPosition());
                assertArrayEquals(
                        old.prior().storeIncarnation(), store.metadata().storeIncarnation());
                final var barrier = source.requireOriginalAndCaptureBarrier(
                        old.prior().admission(), old.prior().source());
                assertEquals(old.prior().source().offset() + 1, barrier.exclusiveOffset());
                final var assignment = new SourceAssignment(shard, bytes(32, 0xa8), 2, barrier);
                final var acquiring = leases.acquire(
                                assignment,
                                "managed-successor",
                                successor.sessionIdentity(),
                                System.currentTimeMillis(),
                                120_000)
                        .orElseThrow();
                assertEquals(old.prior().lease().ownerEpoch() + 1, acquiring.ownerEpoch());
                final var reopened = TargetStoreBootstrap.reopen(
                        store,
                        old.prior().scope(),
                        WRITES,
                        budget(),
                        (metadata, scope) -> leaseGuard(leases, acquiring, store, false),
                        new TargetCheckpointRootVerifier.LedgerAuditLimits(8192, 32L << 20, 32_768, 64L << 20));
                final var active = TargetWorkerOwnerActivation.activate(
                        reopened, store, assignment, acquiring, leases, System::currentTimeMillis);
                final var held = new AtomicReference<>(active);
                final Runnable release = () -> {
                    final var previous = held.getAndSet(null);
                    if (previous != null) {
                        assertTrue(leases.release(previous));
                    }
                };
                try {
                    final var outcomes = new TargetPublishOutcomeStore(
                            reopened.backend(), old.prior().scope(), old.prior().lineage(), 16, 1, 1);
                    final TargetStoreBackend.ReadAuthority reads =
                            (metadata, scope) -> leaseGuard(leases, active, store, true);
                    assertThrows(
                            IllegalStateException.class,
                            () -> outcomes.readPulsarUnknown(
                                    budget(), old.prior().admission(), reads));
                    final var unknown = TargetNativeRecoveryRealKafkaTest.appendRecoveryUnknown(
                            source, store, reopened.backend(), old.prior(), leases, active);
                    final var ordered = strict == null
                            ? null
                            : new StrictManagedPulsarRecovery.Active(
                                    originalHistory.history(), store, reopened.backend(), leases, active);
                    final var frontier = strict == null ? unknown.source() : strict.whileUnknown(ordered, unknown);
                    final var settlement = resolvePublished(
                            source,
                            journal,
                            service,
                            reopened.backend(),
                            outcomes,
                            reads,
                            store,
                            leases,
                            active,
                            old,
                            unknown,
                            capability.minimumEvidenceRetentionMs(),
                            sends,
                            strict != null,
                            frontier);
                    if (strict != null) {
                        strict.afterSettlement(ordered, frontier);
                        assertEquals(1, sends.get());
                        return;
                    }
                    final var runtime = historyOnly
                            ? new TargetSourceApplyRuntime(
                                    reopened,
                                    store,
                                    assignment,
                                    active,
                                    TargetSourceObservationMtlsRealKafkaTest.readOnly(leases, active, store),
                                    new TargetSourceApplyRuntime.Limits(8192, 32L << 20, 60_000_000_000L, 16, 1),
                                    System::nanoTime)
                            : null;
                    ManagedPulsarCheckpoint.verify(
                            directory,
                            originalHistory.history(),
                            resources,
                            store,
                            reopened.backend(),
                            leases,
                            active,
                            source,
                            journal,
                            capability.minimumEvidenceRetentionMs(),
                            old,
                            unknown,
                            settlement,
                            service,
                            release,
                            runtime);
                    assertEquals(1, sends.get());
                } finally {
                    release.run();
                }
            }
        }
    }

    private record FirstOwner(Abandoned attempt, TargetBaselinePublicationFixture history) {}

    static TargetBaselinePublicationFixture openOriginal(
            ShardStoreConfig config,
            TargetBaselineKafkaBroker source,
            TargetBaselinePulsarBroker target,
            ArtifactGenerationSet artifacts,
            com.nereusstream.delay.protocol.DeliveryCapabilitySemantic capability,
            OxiaOwnerLeaseStore leases,
            byte[] session,
            AtomicReference<OwnerLease> active)
            throws Exception {
        return openOriginal(config, source, target, artifacts, capability, leases, session, active, null);
    }

    private static TargetBaselinePublicationFixture openOriginal(
            ShardStoreConfig config,
            TargetBaselineKafkaBroker source,
            TargetBaselinePulsarBroker target,
            ArtifactGenerationSet artifacts,
            com.nereusstream.delay.protocol.DeliveryCapabilitySemantic capability,
            OxiaOwnerLeaseStore leases,
            byte[] session,
            AtomicReference<OwnerLease> active,
            String firstOrderingKey)
            throws Exception {
        final var sourceInputs = new TargetBaselinePublicationFixture.Source() {
            @Override
            public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
                final var lease = active.get();
                if (mutation.type() == SystemMutationType.TARGET_PUBLISH_ADMISSION) {
                    requirePublishWriter(leases, lease, mutation);
                } else if (lease != null) {
                    requireCurrent(leases, lease);
                }
                return source.append(mutation);
            }

            @Override
            public KafkaSourcePosition append(PreparedCommand command) throws Exception {
                requireCurrent(leases, active.get());
                return source.append(command);
            }
        };
        return TargetBaselinePublicationFixture.open(
                config.rootPath(),
                TargetBaselinePublicationFixture.freshFixture(),
                target.target(),
                artifacts,
                sourceInputs,
                capability,
                null,
                (store, root, image, at) -> {
                    final var barrier = source.requireOriginalAndCaptureBarrier(image, at);
                    final var assignment = new SourceAssignment(at.shardId(), bytes(32, 0xa7), 1, barrier);
                    final var acquiring = leases.acquire(
                                    assignment, "managed-original", session, System.currentTimeMillis(), 120_000)
                            .orElseThrow();
                    active.set(TargetWorkerOwnerActivation.activate(
                            root, store, assignment, acquiring, leases, System::currentTimeMillis));
                    return identity(active.get(), 0xbc);
                },
                null,
                firstOrderingKey);
    }

    private static FirstOwner publishAndExit(
            ShardStoreConfig config,
            TargetBaselineKafkaBroker source,
            TargetBaselinePulsarBroker target,
            TargetManagedPulsarJournal journal,
            ArtifactGenerationSet artifacts,
            com.nereusstream.delay.protocol.DeliveryCapabilitySemantic capability,
            OxiaOwnerLeaseStore leases,
            byte[] session,
            AtomicInteger sends,
            StrictManagedPulsarRecovery strict)
            throws Exception {
        final var active = new AtomicReference<OwnerLease>();
        try {
            try (var state = openOriginal(
                    config,
                    source,
                    target,
                    artifacts,
                    capability,
                    leases,
                    session,
                    active,
                    strict == null ? null : StrictManagedPulsarRecovery.KEY_A)) {
                final var mapping = strict == null
                        ? TargetManagedPulsarCompletionRealTest.publishBeforeHandoff(
                                state, source, target, journal, artifacts, new AtomicInteger(), sends, false)
                        : TargetManagedPulsarCompletionRealTest.publishAdmitted(
                                state,
                                source,
                                target,
                                journal,
                                artifacts,
                                new AtomicInteger(),
                                sends,
                                false,
                                strict.admit(new StrictManagedPulsarRecovery.Active(
                                        state, state.store(), state.backend(), leases, active.get())));
                assertEquals(
                        TargetQuotaAttemptBudget.Phase.ADMITTED,
                        state.attemptBudget().phase());
                assertNull(state.outcome());
                requireCurrent(leases, active.get());
                source.closeSourceWriter();
                return new FirstOwner(
                        new Abandoned(
                                new TargetNativeRecoveryRealKafkaTest.Prior(
                                                state.fixture(),
                                                state.retryPolicy(),
                                                state.admission(),
                                                state.admissionSource(),
                                                state.attemptBudget(),
                                                active.get(),
                                                state.store().metadata().storeIncarnation())
                                        .evidence(),
                                mapping),
                        state);
            }
        } finally {
            if (active.get() != null) {
                assertTrue(leases.release(active.get()));
            }
        }
    }

    record Settlement(SystemMutation mutation, TargetPublishOutcomeVerifier.Authorization authorization) {}

    static Settlement resolvePublished(
            TargetBaselineKafkaBroker source,
            TargetManagedPulsarJournal resource,
            Service service,
            TargetStoreBackend backend,
            TargetPublishOutcomeStore outcomes,
            TargetStoreBackend.ReadAuthority reads,
            ShardStore store,
            OxiaOwnerLeaseStore leases,
            OwnerLease active,
            Abandoned old,
            TargetNativeRecoveryRealKafkaTest.RecoveryHold hold,
            long minimumRetentionMs,
            AtomicInteger sends,
            boolean direct,
            KafkaSourcePosition frontier)
            throws Exception {
        assertEquals(frontier, store.appliedShardLogPosition());
        final var prior = old.prior();
        final var scope = prior.scope();
        final var unknown = outcomes.readPulsarUnknown(budget(), prior.admission(), reads);
        assertEquals(prior.source(), unknown.admissionSource());
        assertEquals(hold.source(), unknown.unknownSource());
        final var admission =
                TargetPublishAdmissionBody.decode(unknown.admission().canonicalBody());
        final var publication = admission.publication();
        assertEquals(
                frontier.offset() + 1,
                source.requireOriginalAndCaptureBarrier(prior.admission(), prior.source())
                        .exclusiveOffset());
        assertEquals(
                frontier.offset() + 1,
                source.requireOriginalAndCaptureBarrier(hold.mutation(), hold.source())
                        .exclusiveOffset());
        resource.requireResolutionRetention(minimumRetentionMs);
        try (var reopened = resource.open(() -> requireCurrent(leases, active));
                var io = new ThreadPoolExecutor(
                        1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(1), new ThreadPoolExecutor.AbortPolicy())) {
            assertEquals(3, reopened.replayedRecords());
            final var journal = reopened.journal();
            final var mapping =
                    journal.targetMapping(admission.publishAttemptId()).orElseThrow();
            assertArrayEquals(old.mapping().canonicalBytes(), mapping.canonicalBytes());
            assertEquals(PulsarAttemptJournal.AttemptState.PUBLISHED, journal.state(mapping.mappingId()));
            assertEquals(
                    List.of(
                            PulsarAttemptJournal.RecordKind.MAPPED,
                            PulsarAttemptJournal.RecordKind.OWNERSHIP_STARTED,
                            PulsarAttemptJournal.RecordKind.PUBLISHED),
                    journal.records().stream()
                            .map(PulsarAttemptJournal.JournalRecord::kind)
                            .toList());
            final var cursor = journal.evidenceCursor(
                            mapping.producer(), publication.channel().context().evidenceGeneration())
                    .orElseThrow();
            assertTrue(cursor.isTarget());
            assertEquals(resource.resource().partition(), cursor.physicalPartition());
            assertArrayEquals(resource.resource().resourceIncarnation(), cursor.evidenceResourceIncarnation());
            assertEquals(resource.resource().physicalTopic(), cursor.physicalTopic());
            assertEquals(resource.resource().physicalTopicCreationTimestamp(), cursor.physicalTopicCreationTimestamp());
            final var context = new AtomicReference<OutcomeContext>();
            final var signings = new AtomicInteger();
            final var signer =
                    new TargetPublishOutcomeMutationFactory(3, service.keys().getPrivate(), at -> {
                        requireCurrent(leases, active);
                        assertEquals(context.get().observedAt(), at);
                        service.requireCurrent(service.identity());
                    });
            final var discovery = new TargetPublishRecoveryDiscovery(backend, scope, prior.lineage());
            final long beforeDiscovery = store.latestSequenceNumber();
            final var page = discovery.scanPulsarUnknown(budget(), null, 1, reads);
            final var reference = page.entries().getFirst();
            assertEquals(TargetPublishRecoveryDiscovery.Stop.PAGE_LIMIT, page.stop());
            assertEquals(prior.source(), reference.source());
            assertTrue(discovery
                    .scanPulsarUnknown(budget(), page.continuation(), 1, reads)
                    .complete());
            final var replay = new TargetSystemReplayStore(backend, scope, prior.lineage(), 16, 1);
            final var caller = Thread.currentThread();
            final var retained = new AtomicReference<SystemMutation>();
            final var mayReplaceAfter = new AtomicReference<SystemMutationResult>();
            final Supplier<CompletableFuture<Optional<SystemMutation>>> load =
                    () -> TargetWorkerHostTestBridge.preparePulsarRecovery(
                            journal,
                            resource::requireOpen,
                            (selected, published) -> {
                                assertFalse(caller == Thread.currentThread());
                                assertArrayEquals(mapping.canonicalBytes(), published.canonicalBytes());
                                selected.requireImage(prior.admission(), prior.source());
                                try {
                                    source.requireOriginalAndCaptureBarrier(prior.admission(), prior.source());
                                    source.requireOriginalAndCaptureBarrier(hold.mutation(), hold.source());
                                    resource.requireResolutionRetention(minimumRetentionMs);
                                } catch (Exception failure) {
                                    throw new IllegalStateException(
                                            "original Source/Journal protection unavailable", failure);
                                }
                                final var actualContext = publishedContext(
                                        admission,
                                        prior.policy(),
                                        service.validUntil() - (mayReplaceAfter.get() == null ? 1 : 0));
                                context.set(actualContext);
                                return Optional.of(new TargetPublishRecoveryMaintenance.PulsarInput(
                                        prior.admission(),
                                        service.identity(),
                                        actualContext,
                                        signer,
                                        service.keys().getPublic(),
                                        (exact, writer, candidate, observedCursor, evidence) -> {
                                            service.requireCurrent(writer);
                                            resource.requireOpen();
                                            assertArrayEquals(mapping.canonicalBytes(), candidate.canonicalBytes());
                                            assertEquals(cursor, observedCursor);
                                            unknown.requireSame(exact);
                                            assertEquals(
                                                    PublishEvidenceKind.PULSAR_ATTEMPT_JOURNAL,
                                                    evidence.evidenceKind());
                                            assertEquals(
                                                    EvidenceVerificationStatus.VERIFIED_PUBLISHED,
                                                    evidence.verificationStatus());
                                        },
                                        (sign, readSourceFirst) -> {
                                            final var previous = retained.get();
                                            final var approved = mayReplaceAfter.getAndSet(null);
                                            if (previous == null || approved != null) {
                                                if (approved != null) {
                                                    final var actual = readSourceFirst
                                                            .apply(previous)
                                                            .orElseThrow();
                                                    assertArrayEquals(approved.encode(), actual.encode());
                                                    assertEquals(ApplyStatus.REJECTED, actual.applyStatus());
                                                }
                                                signings.incrementAndGet();
                                                retained.set(sign.get());
                                            }
                                            return Optional.of(retained.get());
                                        }));
                            },
                            io,
                            reference,
                            image -> outcomes.readPulsarUnknown(budget(), image, reads),
                            image -> replay.appliedResult(budget(), image, reads),
                            () -> requireCurrent(leases, active));
            final var firstProposal = load.get().get(30, TimeUnit.SECONDS).orElseThrow();
            assertEquals(beforeDiscovery, store.latestSequenceNumber());

            final SystemMutation resolved;
            final KafkaSourcePosition previous;
            if (direct) {
                // Losing the independent SERVICE permission cannot turn a real Journal ACK into a settlement.
                final var denied = new IllegalStateException("independent SERVICE authorization unavailable");
                assertEquals(
                        denied,
                        assertThrows(
                                IllegalStateException.class,
                                () -> signer.createPulsarResolution(
                                        unknown,
                                        journal,
                                        service.identity(),
                                        context.get(),
                                        (u, writer, candidate, position, evidence) -> {
                                            throw denied;
                                        })));
                unknown.requireSame(outcomes.readPulsarUnknown(budget(), prior.admission(), reads));
                assertEquals(beforeDiscovery, store.latestSequenceNumber());
                assertEquals(1, signings.get());
                previous = frontier;
                resolved = firstProposal;
            } else {
                // The independent Source authorizer has not yet enabled the SERVICE writer for this handoff.
                final var rejectedAt = source.appendRecovery(firstProposal, () -> requireCurrent(leases, active));
                assertEquals(frontier.offset() + 1, rejectedAt.offset());
                assertEquals(
                        rejectedAt.offset() + 1,
                        source.requireOriginalAndCaptureBarrier(firstProposal, rejectedAt)
                                .exclusiveOffset());
                final var rejected = outcomes.commit(
                        outcomes.prepareFirst(budget(), firstProposal, rejectedAt, (s, author, image, position) -> {
                            assertEquals(service.identity(), author);
                            assertEquals(rejectedAt, position);
                            return null;
                        }),
                        (metadata, requested, mutation) -> leaseGuard(leases, active, store, true));
                assertEquals(ApplyStatus.REJECTED, rejected.applyStatus());
                assertEquals(StableCode.UNAUTHORIZED_SYSTEM_MUTATION, rejected.stableCode());
                final var rejectedFirst = TargetBaselinePublicationFixture.result(
                        store,
                        Bytes.concat(
                                new byte[] {TargetKeyCodec.RESULT_SYSTEM_TAG, TargetKeyCodec.KEY_FORMAT},
                                firstProposal.systemMutationId()));
                final var rejectedPosition = TargetBaselinePublicationFixture.result(
                        store,
                        Bytes.concat(
                                new byte[] {TargetKeyCodec.RESULT_POSITION_TAG, TargetKeyCodec.KEY_FORMAT},
                                rejectedAt.canonicalBytes()));
                rejectedPosition.requireFirst(rejectedFirst);
                assertArrayEquals(rejected.encode(), rejectedFirst.typedPayload());
                unknown.requireSame(outcomes.readPulsarUnknown(budget(), prior.admission(), reads));
                final long beforeRepoll = store.latestSequenceNumber();
                assertTrue(load.get().get(30, TimeUnit.SECONDS).isEmpty());
                assertArrayEquals(firstProposal.encodeFrame(), retained.get().encodeFrame());
                assertEquals(1, signings.get());
                assertEquals(beforeRepoll, store.latestSequenceNumber());
                assertEquals(
                        rejectedAt.offset() + 1,
                        source.requireOriginalAndCaptureBarrier(firstProposal, rejectedAt)
                                .exclusiveOffset());

                // A controlled change of Source authorization explicitly permits replacing this exact rejected first.
                mayReplaceAfter.set(rejected);
                resolved = load.get().get(30, TimeUnit.SECONDS).orElseThrow();
                assertFalse(java.util.Arrays.equals(firstProposal.systemMutationId(), resolved.systemMutationId()));
                assertEquals(2, signings.get());
                previous = rejectedAt;
            }
            final var decoded = SystemMutation.decodeTargetFrame(resolved.encodeFrame());
            final var outcome = PublishOutcomeBody.decodeEvidenceResolution(decoded.canonicalBody());
            assertEquals(ProtocolTuple.currentSystemMutation(), outcome.requiredTuple());
            final var evidence = PublishEvidence.decode(outcome.evidence());
            journal.requireTargetPublishedEvidence(mapping, publication, prior.source(), cursor, evidence);
            resource.requireResolutionRetention(minimumRetentionMs);
            unknown.requireSame(outcomes.readPulsarUnknown(budget(), prior.admission(), reads));
            final Runnable handoff = () -> {
                requireCurrent(leases, active);
                resource.requireOpen();
                service.requireCurrent(AuthorIdentity.decode(decoded.authorIdentity()));
                assertTrue(decoded.verifySignature(service.keys().getPublic()));
            };
            final var at = source.appendRecovery(decoded, handoff);
            assertEquals(previous.offset() + 1, at.offset());
            assertEquals(
                    at.offset() + 1,
                    source.requireOriginalAndCaptureBarrier(decoded, at).exclusiveOffset());
            final var evidenceContext = new TargetPublishOutcomeVerifier.EvidenceContext(
                    prior.admission(),
                    (p, e, a, b) -> {
                        throw new IllegalStateException("SERVICE cannot supply initial ACK evidence");
                    },
                    (p, e, c, a, u, r) -> {
                        // The independent Broker observation and retained Journal check happened outside this Store
                        // view.
                        resource.requireOpen();
                        service.requireCurrent(service.identity());
                        assertArrayEquals(publication.canonicalBytes(), p.canonicalBytes());
                        assertArrayEquals(evidence.canonicalBytes(), e.canonicalBytes());
                        assertEquals(cursor, c);
                        assertEquals(prior.source(), a);
                        assertEquals(hold.source(), u);
                        assertEquals(at, r);
                    });
            final var observed = context.get().observedAt();
            final var authorization = new TargetPublishOutcomeVerifier.Authorization(
                    service.keys().getPublic(),
                    ProtocolTuple.currentSystemMutation(),
                    identity(active, 0xbd, admission.owner().deploymentId()),
                    1,
                    1000,
                    30_000,
                    (s, w, p, t) ->
                            scope.equals(s) && service.identity().equals(w) && at.equals(p) && observed.equals(t),
                    new TargetPublishOutcomeVerifier.RetryContext(prior.admission(), prior.admission(), prior.policy()),
                    evidenceContext);
            commitAndVerify(
                    store,
                    leases,
                    active,
                    prior,
                    hold,
                    unknown,
                    outcomes,
                    replay,
                    reads,
                    decoded,
                    at,
                    cursor,
                    service,
                    authorization,
                    GenerationAggregateState.PUBLISHED);
            assertEquals(1, sends.get());
            if (!direct) {
                System.out.printf(
                        "Managed successor P1 bounded Store scan and owned I/O preparation: "
                                + "SDK SEND=1, PUBLISHED journal sequence=%d, epoch %d→%d, "
                                + "K1 Admission/UNKNOWN/rejected/accepted offsets=%d/%d/%d/%d, "
                                + "no repeat after rejected first; META cursor and retained charge; replay writes=0%n",
                        mapping.sequenceId(),
                        prior.lease().ownerEpoch(),
                        active.ownerEpoch(),
                        prior.source().offset(),
                        hold.source().offset(),
                        previous.offset(),
                        at.offset());
            }
            return new Settlement(decoded, authorization);
        }
    }

    static void commitAndVerify(
            ShardStore store,
            OxiaOwnerLeaseStore leases,
            OwnerLease active,
            TargetNativeRecoveryRealKafkaTest.PriorAdmission prior,
            TargetNativeRecoveryRealKafkaTest.RecoveryHold hold,
            TargetPublishOutcomeStore.PulsarUnknown unknown,
            TargetPublishOutcomeStore outcomes,
            TargetSystemReplayStore replay,
            TargetStoreBackend.ReadAuthority reads,
            SystemMutation decoded,
            KafkaSourcePosition at,
            com.nereusstream.delay.protocol.EvidenceCursor cursor,
            Service service,
            TargetPublishOutcomeVerifier.Authorization authorization,
            GenerationAggregateState terminal) {
        final var scope = prior.scope();
        final var prepared = outcomes.prepareFirst(budget(), decoded, at, (requested, author, image, position) -> {
            assertEquals(scope, requested);
            service.requireCurrent(author);
            assertEquals(at, position);
            assertArrayEquals(decoded.encodeFrame(), image.encodeFrame());
            return authorization;
        });
        final long sequence = store.shardMutationSequence();
        final var first = outcomes.commit(prepared, (metadata, requested, mutation) -> {
            assertEquals(scope, requested);
            assertEquals(at, mutation.quota().counters().mutation().source());
            return leaseGuard(leases, active, store, true);
        });
        assertEquals(ApplyStatus.APPLIED, first.applyStatus());
        assertEquals(sequence + 1, store.shardMutationSequence());
        assertEquals(at, store.appliedShardLogPosition());
        assertSystemResult(store, hold.mutation(), hold.source(), StableCode.RECOVERY_FIRST_SEND_UNCERTAIN);
        assertSystemResult(store, decoded, at);
        assertEquals(List.of(cursor), store.runtimeMetadata().evidenceCursors());
        final byte[] cursorSeed = store.get(ColumnFamily.META, KeyCodec.metaFixed(6));
        assertEquals(
                List.of(cursor),
                StoreRuntimeMetadata.decodeEvidenceCursors(
                        TargetValueEnvelope.decode(cursorSeed, 1).payload()));
        requireSettled(store, unknown, at, terminal);
        final long after = store.latestSequenceNumber();
        final var repeated = replay.commit(
                replay.prepareIfPresent(budget(), decoded, at).orElseThrow(),
                (metadata, requested, mutation) -> {
                    throw new AssertionError("same position cannot write");
                },
                reads);
        assertArrayEquals(first.encode(), repeated.encode());
        assertEquals(after, store.latestSequenceNumber());
    }

    private static void requireSettled(
            ShardStore store,
            TargetPublishOutcomeStore.PulsarUnknown unknown,
            KafkaSourcePosition at,
            GenerationAggregateState terminal) {
        final var budget = unknown.budget();
        final byte[] key = Bytes.concat(
                new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT},
                budget.publishAttemptId());
        final var resolved = TargetQuotaAttemptBudget.decodeForStore(
                key,
                TargetValueEnvelope.decode(store.get(ColumnFamily.META, key), TargetQuotaAttemptBudget.VALUE_TYPE)
                        .payload(),
                at.shardId());
        assertEquals(TargetQuotaAttemptBudget.Phase.RESOLVED_AWAITING_FLOOR, resolved.phase());
        assertEquals(at, resolved.resolvedAt().source());
        assertEquals(budget.commitment(), resolved.commitment());
        assertEquals(budget.commitment(), resolved.effectiveCharge());
        assertEquals(budget.allocated(), resolved.allocated());
        assertNull(resolved.floorDigest());
        assertEquals(0, resolved.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertEquals(0, resolved.effectiveCharge().amount(CapacityDimension.INFLIGHT_BYTES));
        final byte[] messageKey = TargetKeyCodec.message(budget.locator().messageId());
        final var message = TargetMessageRecord.decodeForStore(
                messageKey,
                TargetValueEnvelope.decode(store.get(ColumnFamily.ID, messageKey), TargetMessageRecord.VALUE_TYPE)
                        .payload(),
                at.shardId());
        assertEquals(terminal, message.aggregateState());
        assertEquals(CurrentSendWorkKind.NONE, message.runtime().currentWorkKind());
        assertTrue(message.runtime().attemptObligations().isEmpty());
    }

    static OutcomeContext publishedContext(
            TargetPublishAdmissionBody admission, RetryPolicySemantic policy, long retryUntil) {
        final long first = admission.decisionTime().latestEpochMs();
        final var time = clock(Math.max(first, System.currentTimeMillis()));
        final byte[] decision = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.uint32(out, 1, 1);
            CanonicalProtobuf.bytes(out, 2, policy.ref().canonicalBytes());
            CanonicalProtobuf.uint32(out, 3, admission.attemptNo());
            CanonicalProtobuf.int64(out, 4, first);
            CanonicalProtobuf.int64(
                    out,
                    5,
                    Math.min(
                            admission.nativePublication() == null
                                    ? admission.publication().expireAtEpochMs()
                                    : admission.nativePublication().expireAtEpochMs(),
                            Math.addExact(first, policy.maxRetryDurationMs())));
            CanonicalProtobuf.uint32(out, 7, 1);
            CanonicalProtobuf.uint32(out, 8, StableCode.OK.wireValue());
            CanonicalProtobuf.uint32(out, 9, RetryJitter.MESSAGE_PUBLISH);
        });
        return new OutcomeContext(retryUntil, 0, admission.outcomeTransfer(), time, decision);
    }

    record Abandoned(TargetNativeRecoveryRealKafkaTest.PriorAdmission prior, PulsarAttemptJournal.Mapping mapping) {}

    /** Explicit isolated configuration, independent from anything read out of the Journal. */
    record Service(AuthorIdentity identity, KeyPair keys, long validUntil) {
        void requireCurrent(AuthorIdentity actual) {
            assertEquals(identity, actual);
            assertTrue(System.currentTimeMillis() < validUntil);
        }
    }
}
