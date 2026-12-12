package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.BoundedDestinationPublishAdapter;
import com.nereusstream.delay.adapter.DestinationPhysicalAdmission;
import com.nereusstream.delay.adapter.DestinationPublishResult;
import com.nereusstream.delay.adapter.PulsarAttemptJournal;
import com.nereusstream.delay.adapter.PulsarPreparedRecordFactory;
import com.nereusstream.delay.adapter.TargetOrdinaryPublishRequest;
import com.nereusstream.delay.ownership.TargetPublishOutcomeMutationFactory;
import com.nereusstream.delay.ownership.TargetPulsarPublishExecutor;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.ChannelKind;
import com.nereusstream.delay.protocol.DeliveryCapabilitySemantic;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PayloadForPublish;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PulsarPreparedRecord;
import com.nereusstream.delay.protocol.ResolvedPayload;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetDispatchCompatibility;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import com.nereusstream.delay.transport.TargetBaselinePulsarBroker;
import com.nereusstream.delay.transport.TargetManagedPulsarJournal;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A real Managed SEND/Journal PUBLISHED followed by a definite pre-append Outcome handoff failure. */
class TargetManagedPulsarCompletionRealTest {
    @TempDir
    Path directory;

    @Test
    @Tag("real-service")
    void retryCompletionReusesSignedOutcomeWithoutAnotherManagedSend() throws Exception {
        withManagedState(directory, TargetManagedPulsarCompletionRealTest::exercise);
    }

    @FunctionalInterface
    interface ManagedScenario {
        void run(
                TargetBaselinePublicationFixture state,
                TargetBaselineKafkaBroker source,
                TargetBaselinePulsarBroker target,
                TargetManagedPulsarJournal journal,
                ArtifactGenerationSet artifacts,
                AtomicInteger outcomeAppends)
                throws Exception;
    }

    static void withManagedState(Path directory, ManagedScenario scenario) throws Exception {
        TargetBaselinePublicationRealKafkaTest.requireSdk();
        TargetBaselinePulsarPublicationRealTest.requirePulsarSdk();
        final var identity = new TargetProtocolStoreTestFixture();
        final var artifacts = TargetBaselinePublicationRealKafkaTest.artifacts();
        final var outcomeAppends = new AtomicInteger();
        try (var source = new TargetBaselineKafkaBroker(
                        required("kafkaBootstrap"),
                        required("kafkaSourceTopic"),
                        required("kafkaTargetTopic"),
                        identity.scope.shard());
                var target = new TargetBaselinePulsarBroker(
                        required("pulsarServiceUrl"), required("pulsarAdminUrl"), required("pulsarTargetTopic"));
                var journalResource = new TargetManagedPulsarJournal(
                        required("pulsarServiceUrl"),
                        required("pulsarAdminUrl"),
                        required("pulsarTargetTopic") + "-journal",
                        identity.scope.shard())) {
            target.enableManagedDedup();
            // Actual resource/SDK inputs are frozen before the first signed Control/Schedule/Admission.
            final var capability = managedCapability(journalResource, artifacts);
            try (var state = TargetBaselinePublicationFixture.openManagedPulsar(
                    directory,
                    target.target(),
                    artifacts,
                    new TargetBaselinePublicationFixture.Source() {
                        @Override
                        public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
                            if (mutation.type() == SystemMutationType.PUBLISH_OUTCOME) {
                                outcomeAppends.incrementAndGet();
                            }
                            return source.append(mutation);
                        }

                        @Override
                        public KafkaSourcePosition append(PreparedCommand command) throws Exception {
                            return source.append(command);
                        }
                    },
                    capability)) {
                scenario.run(state, source, target, journalResource, artifacts, outcomeAppends);
            }
        }
    }

    private static DeliveryCapabilitySemantic managedCapability(
            TargetManagedPulsarJournal journal, ArtifactGenerationSet artifacts) throws Exception {
        return managedCapability(journal.brokerResource(), journal.resource().partition(), artifacts);
    }

    static DeliveryCapabilitySemantic managedCapability(
            com.nereusstream.delay.protocol.BrokerResourceIdentity journal,
            int partition,
            ArtifactGenerationSet artifacts)
            throws Exception {
        final var original = TargetDispatchCompatibility.decode(
                        TargetBaselinePublicationFixture.vector("target-compatibility", "pulsar.journal.dispatch"))
                .capability();
        return new DeliveryCapabilitySemantic(
                original.adapterKind(),
                original.outcomeCapability(),
                original.timingCapabilityBits(),
                journal,
                Math.addExact(partition, 1),
                original.minimumEvidenceRetentionMs(),
                original.minimumDedupHorizonMs(),
                original.maximumCertifiedProducerKeys(),
                original.brokerPrerequisiteDigest(),
                artifacts.p1SourceLockDigest(),
                original.adapterConformanceVersion(),
                original.rejectionClassifierVersion());
    }

    private static void exercise(
            TargetBaselinePublicationFixture state,
            TargetBaselineKafkaBroker source,
            TargetBaselinePulsarBroker target,
            TargetManagedPulsarJournal resource,
            ArtifactGenerationSet artifacts,
            AtomicInteger outcomeAppends)
            throws Exception {
        publishBeforeHandoff(state, source, target, resource, artifacts, outcomeAppends, new AtomicInteger(), true);
    }

    static PulsarAttemptJournal.Mapping publishBeforeHandoff(
            TargetBaselinePublicationFixture state,
            TargetBaselineKafkaBroker source,
            TargetBaselinePulsarBroker target,
            TargetManagedPulsarJournal resource,
            ArtifactGenerationSet artifacts,
            AtomicInteger outcomeAppends,
            AtomicInteger sends,
            boolean retry)
            throws Exception {
        assertEquals(
                ChannelKind.PULSAR_DEDUP_PRODUCER, state.channel().context().kind());
        final long delay = state.deliverAtEpochMs() - System.currentTimeMillis();
        if (delay > 0) {
            if (delay > 5000) {
                throw new IllegalStateException("managed fixture due time exceeds this bounded scenario");
            }
            TimeUnit.MILLISECONDS.sleep(delay);
        }
        final var admitted = state.admit(System.currentTimeMillis());
        assertEquals(5, state.admissionSource().offset());
        return publishAdmitted(state, source, target, resource, artifacts, outcomeAppends, sends, retry, admitted);
    }

    static PulsarAttemptJournal.Mapping publishAdmitted(
            TargetBaselinePublicationFixture state,
            TargetBaselineKafkaBroker source,
            TargetBaselinePulsarBroker target,
            TargetManagedPulsarJournal resource,
            ArtifactGenerationSet artifacts,
            AtomicInteger outcomeAppends,
            AtomicInteger sends,
            boolean retry,
            TargetPublishAdmissionStore.Applied admitted)
            throws Exception {
        assertEquals(4, admitted.body().bodyVersion());
        final byte[] budgetKey = Bytes.concat(
                new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT},
                admitted.body().publishAttemptId());
        final byte[] admittedBudget = state.store().get(ColumnFamily.META, budgetKey);
        assertNotNull(admittedBudget);
        final var payload = PayloadForPublish.inline(state.message().inlinePayload());
        final var resolved = ResolvedPayload.of(state.message().inlinePayload());
        final var request = TargetOrdinaryPublishRequest.fromApplied(admitted, payload, resolved, artifacts);
        final var handoffs = new AtomicInteger();
        final var authenticated = new AtomicInteger();
        final var record = new AtomicReference<PulsarPreparedRecord>();
        final var actual = new AtomicReference<DestinationPublishResult>();
        final var signed = new AtomicReference<SystemMutation>();
        final var firstHandoff = new CompletableFuture<Void>();
        final var completed = new CompletableFuture<SystemMutationResult>();
        final var verificationFailure = new CompletableFuture<Void>();
        final var expectedFailure = new IllegalStateException("controlled failure before the first Source append");
        final var io = new ThreadPoolExecutor(
                1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4), new ThreadPoolExecutor.AbortPolicy());
        final var physical = new DestinationPhysicalAdmission(1, 1 << 20);
        physical.registerTargetCluster(target.resource().authenticatedClusterId(), 1, 1 << 20);
        physical.registerTargetChannel(new DestinationPhysicalAdmission.TargetChannelSpec(
                state.channel(), target.target(), 1, 1 << 20, 1, 1 << 20));
        physical.openTargetReady(state.channel());
        PulsarAttemptJournal.Mapping mapping;
        List<PulsarAttemptJournal.RecordKind> durableKinds;
        try {
            try (var live = resource.open(() -> {
                        source.requireOpen();
                        assertFalse(state.store().isClosed());
                    });
                    var bounded = new BoundedDestinationPublishAdapter(
                            target.adapter(state.channel(), sends), physical,
                            TargetBaselinePublicationRealKafkaTest.workClasses(), io)) {
                assertEquals(0, live.replayedRecords());
                final var sender = new TargetPulsarPublishExecutor(
                        live.journal(),
                        bounded,
                        artifacts,
                        state::currentApplied,
                        (publication, prepared, generation) -> {
                            state.requireCurrent(request);
                            PulsarPreparedRecordFactory.requireTargetBinding(publication, prepared, generation);
                            return null;
                        },
                        (applied, prepared, result) -> {
                            try {
                                admitted.requireSame(applied);
                                target.requireManagedPublished(request, prepared, artifacts, result);
                                record.set(prepared);
                                actual.set(result);
                                authenticated.incrementAndGet();
                                return state.outcomeContext(request, result);
                            } catch (Exception | AssertionError failure) {
                                verificationFailure.completeExceptionally(failure);
                                throw new IllegalStateException(
                                        "actual managed ACK/record authentication failed", failure);
                            }
                        },
                        new TargetPublishOutcomeMutationFactory(
                                1, state.fixture().keys.getPrivate()),
                        mutation -> {
                            if (handoffs.incrementAndGet() == 1) {
                                signed.set(mutation);
                                firstHandoff.complete(null);
                                throw expectedFailure;
                            }
                            try {
                                assertArrayEquals(signed.get().encodeFrame(), mutation.encodeFrame());
                                completed.complete(state.applyOutcome(mutation, actual.get()));
                            } catch (Exception | AssertionError failure) {
                                completed.completeExceptionally(failure);
                                throw new IllegalStateException("actual retry Source append/apply failed", failure);
                            }
                        },
                        io);
                final var submission = sender.submit(payload, resolved);
                CompletableFuture.anyOf(firstHandoff, verificationFailure).get(60, TimeUnit.SECONDS);
                io.submit(() -> {}).get(10, TimeUnit.SECONDS);
                assertSame(expectedFailure, submission.failure().orElseThrow());
                assertFalse(submission.handedOff());
                assertEquals(0, outcomeAppends.get());
                assertEquals(state.admissionSource(), state.store().appliedShardLogPosition());
                assertNull(state.outcome());
                assertEquals(
                        GenerationAggregateState.PUBLISHING, state.message().aggregateState());
                assertEquals(
                        CurrentSendWorkKind.PUBLISHING,
                        state.message().runtime().currentWorkKind());
                assertArrayEquals(admittedBudget, state.store().get(ColumnFamily.META, budgetKey));
                mapping = live.journal()
                        .targetMapping(admitted.body().publishAttemptId())
                        .orElseThrow();
                assertEquals(
                        PulsarAttemptJournal.AttemptState.PUBLISHED,
                        live.journal().state(mapping.mappingId()));
                durableKinds = live.journal().records().stream()
                        .map(PulsarAttemptJournal.JournalRecord::kind)
                        .toList();
                assertEquals(
                        List.of(
                                PulsarAttemptJournal.RecordKind.MAPPED,
                                PulsarAttemptJournal.RecordKind.OWNERSHIP_STARTED,
                                PulsarAttemptJournal.RecordKind.PUBLISHED),
                        durableKinds);
                assertNotNull(record.get());
                assertArrayEquals(
                        signed.get().encodeFrame(),
                        submission.mutation().orElseThrow().encodeFrame());
                assertEquals(1, sends.get());
                assertEquals(1, authenticated.get());
                if (!retry) {
                    return mapping;
                }
                sender.retryCompletion();
                final var first = completed.get(60, TimeUnit.SECONDS);
                io.submit(() -> {}).get(10, TimeUnit.SECONDS);
                assertEquals(ApplyStatus.APPLIED, first.applyStatus());
                assertTrue(submission.handedOff());
                assertTrue(submission.failure().isEmpty());
                assertEquals(2, handoffs.get());
                assertEquals(1, outcomeAppends.get());
                assertEquals(1, sends.get());
                assertEquals(1, authenticated.get());
                assertEquals(
                        durableKinds,
                        live.journal().records().stream()
                                .map(PulsarAttemptJournal.JournalRecord::kind)
                                .toList());
                assertArrayEquals(signed.get().encodeFrame(), state.outcome().encodeFrame());
                assertEquals(6, state.outcomeSource().offset());
                source.requireOriginal(state.outcome(), state.outcomeSource());
                state.assertPublished();
                assertEquals(0, physical.workerSnapshot().activeRequests());
                assertEquals(0, physical.workerSnapshot().activeBytes());
            }
            // The original producer/reader are closed; the production openTarget path replays actual Broker records.
            try (var reopened = resource.open(() -> {
                source.requireOpen();
                assertFalse(state.store().isClosed());
            })) {
                assertEquals(3, reopened.replayedRecords());
                final var retained = reopened.journal()
                        .targetMapping(admitted.body().publishAttemptId())
                        .orElseThrow();
                assertArrayEquals(mapping.canonicalBytes(), retained.canonicalBytes());
                assertEquals(mapping.sequenceId(), retained.sequenceId());
                assertEquals(
                        PulsarAttemptJournal.AttemptState.PUBLISHED,
                        reopened.journal().state(retained.mappingId()));
                assertEquals(
                        durableKinds,
                        reopened.journal().records().stream()
                                .map(PulsarAttemptJournal.JournalRecord::kind)
                                .toList());
                assertEquals(1, sends.get());
                target.requireManagedPublished(request, record.get(), artifacts, actual.get());
                System.out.println("Managed P1 completion retry: SDK SEND calls=1, handoffs=2, Source appends=1; "
                        + "identical signed Outcome APPLIED at Source6; Journal reopened PUBLISHED mapping/sequence="
                        + mapping.sequenceId()
                        + "; retained budget/inflight=0 preserved. Pending settleApplied not invoked.");
            }
            return mapping;
        } finally {
            io.shutdown();
            if (!io.awaitTermination(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("original managed completion executor has not exited");
            }
        }
    }
}
