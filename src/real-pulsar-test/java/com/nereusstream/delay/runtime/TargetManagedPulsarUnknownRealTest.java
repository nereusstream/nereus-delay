package com.nereusstream.delay.runtime;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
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
import com.nereusstream.delay.protocol.PayloadForPublish;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.ResolvedPayload;
import com.nereusstream.delay.protocol.StableCode;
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
import org.apache.pulsar.client.api.PulsarClientException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A real Broker SEND rejection remains UNKNOWN and retains its post-ownership Producer slot. */
class TargetManagedPulsarUnknownRealTest {
    @TempDir
    Path directory;

    @Test
    @Tag("real-service")
    void brokerRejectionAppliesUnknownAndReopenedJournalKeepsSequenceBlocked() throws Exception {
        TargetManagedPulsarCompletionRealTest.withManagedState(directory, TargetManagedPulsarUnknownRealTest::exercise);
    }

    private static void exercise(
            TargetBaselinePublicationFixture state,
            TargetBaselineKafkaBroker source,
            TargetBaselinePulsarBroker target,
            TargetManagedPulsarJournal resource,
            ArtifactGenerationSet artifacts,
            AtomicInteger outcomeAppends)
            throws Exception {
        final long delay = state.deliverAtEpochMs() - System.currentTimeMillis();
        if (delay > 0) {
            if (delay > 5000) {
                throw new IllegalStateException("managed fixture due time exceeds this bounded scenario");
            }
            TimeUnit.MILLISECONDS.sleep(delay);
        }
        final var admitted = state.admit(System.currentTimeMillis());
        assertEquals(5, state.admissionSource().offset());
        final var payload = PayloadForPublish.inline(state.message().inlinePayload());
        final var resolved = ResolvedPayload.of(state.message().inlinePayload());
        assertTrue(resolved.length() > 1);
        assertTrue(resolved.length() < 1 << 20);
        final var request = TargetOrdinaryPublishRequest.fromApplied(admitted, payload, resolved, artifacts);
        // This is below the SDK/global limit; only this original business topic receives the fault policy.
        target.limitMessageSize(1);
        final var sends = new AtomicInteger();
        final var sdkFailure = new CompletableFuture<Throwable>();
        final var observed = new AtomicReference<DestinationPublishResult>();
        final var completed = new CompletableFuture<SystemMutationResult>();
        final var verificationFailure = new CompletableFuture<Void>();
        final var io = new ThreadPoolExecutor(
                1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4), new ThreadPoolExecutor.AbortPolicy());
        final var physical = new DestinationPhysicalAdmission(1, 1 << 20);
        physical.registerTargetCluster(target.resource().authenticatedClusterId(), 1, 1 << 20);
        physical.registerTargetChannel(new DestinationPhysicalAdmission.TargetChannelSpec(
                state.channel(), target.target(), 1, 1 << 20, 1, 1 << 20));
        physical.openTargetReady(state.channel());
        final var identity = PulsarPreparedRecordFactory.targetJournalIdentity(
                request.publication(), admitted.message(), payload, admitted.source());
        PulsarAttemptJournal.Mapping mapping;
        try {
            try (var live = resource.open(() -> {
                        source.requireOpen();
                        assertFalse(state.store().isClosed());
                    });
                    var bounded = new BoundedDestinationPublishAdapter(
                            target.adapter(state.channel(), sends, sdkFailure::complete), physical,
                            TargetBaselinePublicationRealKafkaTest.workClasses(), io)) {
                assertEquals(0, live.replayedRecords());
                final var sender = new TargetPulsarPublishExecutor(
                        live.journal(),
                        bounded,
                        artifacts,
                        state::currentApplied,
                        (publication, record, generation) -> {
                            state.requireCurrent(request);
                            PulsarPreparedRecordFactory.requireTargetBinding(publication, record, generation);
                            return null;
                        },
                        (applied, record, result) -> {
                            try {
                                admitted.requireSame(applied);
                                assertEquals(DestinationPublishResult.Disposition.UNKNOWN, result.disposition());
                                assertEquals(StableCode.ENQUEUE_RESULT_UNCERTAIN, result.stableCode());
                                assertNull(result.evidence());
                                observed.set(result);
                                return state.outcomeContext(request, result);
                            } catch (RuntimeException | AssertionError failure) {
                                verificationFailure.completeExceptionally(failure);
                                throw failure;
                            }
                        },
                        new TargetPublishOutcomeMutationFactory(
                                1, state.fixture().keys.getPrivate()),
                        mutation -> {
                            try {
                                completed.complete(state.applyOutcome(mutation, observed.get()));
                            } catch (Exception | AssertionError failure) {
                                completed.completeExceptionally(failure);
                                throw new IllegalStateException("actual UNKNOWN Source append/apply failed", failure);
                            }
                        },
                        io);
                final var submission = sender.submit(payload, resolved);
                CompletableFuture.anyOf(completed, verificationFailure).get(60, TimeUnit.SECONDS);
                final var first = completed.get(10, TimeUnit.SECONDS);
                io.submit(() -> {}).get(10, TimeUnit.SECONDS);
                final var failure = PulsarClientException.unwrap(sdkFailure.get(10, TimeUnit.SECONDS));
                assertInstanceOf(PulsarClientException.NotAllowedException.class, failure);
                assertEquals(1, sends.get());
                assertEquals(1, outcomeAppends.get());
                assertEquals(ApplyStatus.APPLIED, first.applyStatus());
                assertTrue(submission.handedOff());
                assertTrue(submission.failure().isEmpty());
                assertEquals(
                        DestinationPublishResult.Disposition.UNKNOWN,
                        submission.result().orElseThrow().disposition());
                assertArrayEquals(
                        state.outcome().encodeFrame(),
                        submission.mutation().orElseThrow().encodeFrame());
                assertEquals(
                        3,
                        PublishOutcomeBody.decode(state.outcome().canonicalBody())
                                .sideEffect());
                assertEquals(6, state.outcomeSource().offset());
                source.requireOriginal(state.outcome(), state.outcomeSource());
                state.assertUnknown();
                mapping = live.journal()
                        .targetMapping(admitted.body().publishAttemptId())
                        .orElseThrow();
                requireHeld(live.journal(), mapping, identity);
                assertEquals(0, physical.workerSnapshot().activeRequests());
                assertEquals(0, physical.workerSnapshot().activeBytes());
                System.out.println("Actual SDK SEND rejection retained as UNKNOWN: "
                        + failure.getClass().getName() + ": " + failure.getMessage());
            }
            try (var reopened = resource.open(() -> {
                source.requireOpen();
                assertFalse(state.store().isClosed());
            })) {
                assertEquals(2, reopened.replayedRecords());
                requireHeld(reopened.journal(), mapping, identity);
                assertEquals(1, sends.get());
                state.assertUnknown();
                System.out.println("Managed P1 Broker rejection: SDK SEND calls=1; UNKNOWN Outcome first APPLIED at "
                        + "real Source6; Journal reopened OWNERSHIP_STARTED, original mapping/slot retained; "
                        + "next sequence and duplicate first SEND refused. No RNP or settleApplied qualification.");
            }
        } finally {
            io.shutdown();
            if (!io.awaitTermination(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("original managed UNKNOWN executor has not exited");
            }
        }
    }

    private static void requireHeld(
            PulsarAttemptJournal journal,
            PulsarAttemptJournal.Mapping mapping,
            PulsarAttemptJournal.CurrentAttemptIdentity originalIdentity) {
        assertArrayEquals(
                mapping.canonicalBytes(),
                journal.unresolved(mapping.producer()).orElseThrow().canonicalBytes());
        assertEquals(PulsarAttemptJournal.AttemptState.OWNERSHIP_STARTED, journal.state(mapping.mappingId()));
        assertEquals(
                List.of(PulsarAttemptJournal.RecordKind.MAPPED, PulsarAttemptJournal.RecordKind.OWNERSHIP_STARTED),
                journal.records().stream()
                        .map(PulsarAttemptJournal.JournalRecord::kind)
                        .toList());
        // Directly requesting the next sequence is refused by the unresolved slot, before allocation or SEND.
        final var blocked = assertThrows(
                PulsarAttemptJournal.JournalException.class,
                () -> journal.appendNextCurrent(mapping.producer(), originalIdentity));
        assertEquals("an unresolved lower sequence blocks this Producer", blocked.getMessage());
        assertThrows(
                PulsarAttemptJournal.JournalException.class,
                () -> journal.sendAfterOwnershipStarted(mapping, ignored -> {
                    throw new AssertionError("an observed/replayed ownership marker must not grant another first SEND");
                }));
        assertEquals(2, journal.records().size());
    }
}
