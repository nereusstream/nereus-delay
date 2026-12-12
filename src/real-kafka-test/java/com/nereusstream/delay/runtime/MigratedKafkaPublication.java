package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.assertSystemResult;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.clock;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.BoundedDestinationPublishAdapter;
import com.nereusstream.delay.adapter.DestinationPhysicalAdmission;
import com.nereusstream.delay.adapter.DestinationPublishResult;
import com.nereusstream.delay.ownership.TargetOrdinaryPublishExecutor;
import com.nereusstream.delay.ownership.TargetPublishOutcomeMutationFactory;
import com.nereusstream.delay.ownership.WorkerPublishOutcomeMutationFactory.OutcomeContext;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PayloadForPublish;
import com.nereusstream.delay.protocol.PayloadReference;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.ResolvedPayload;
import com.nereusstream.delay.protocol.RetryJitter;
import com.nereusstream.delay.protocol.RetryPolicySemantic;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetPublishAdmissionBody;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.protocol.TargetQuotaScope;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.security.PublicKey;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

/** One imported ordinary attempt on an isolated K1 Source and destination, under the original local test hold. */
public final class MigratedKafkaPublication {
    private MigratedKafkaPublication() {}

    public static SystemMutation publish(
            TargetBaselineKafkaBroker broker,
            ShardStore store,
            TargetStoreBackend backend,
            TargetQuotaScope scope,
            byte[] lineage,
            TargetClaimRecord claim,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capability,
            Runnable guard,
            BiConsumer<SystemMutation, KafkaSourcePosition> shadow,
            RetryPolicySemantic retry,
            PayloadForPublish payload,
            ResolvedPayload resolved)
            throws Exception {
        final var state = MigratedKafkaAdmission.admit(
                broker, store, backend, scope, lineage, claim, destination, capability, guard, shadow);
        final var applied = state.currentApplied();
        assertEquals(state.admission(), applied.image());
        assertEquals(state.admissionSource(), applied.source());
        assertEquals(claim.owner(), applied.body().owner());
        assertEquals(1, applied.body().attemptNo());
        assertEquals(applied.message().payloadReference(), PayloadReference.fromDescriptor(payload.object()));
        final SystemMutation outcome;
        final var physical = new DestinationPhysicalAdmission(1, 1 << 20);
        physical.registerTargetCluster(broker.target().resource().kafka().authenticatedClusterId(), 1, 1 << 20);
        physical.registerTargetChannel(new DestinationPhysicalAdmission.TargetChannelSpec(
                state.channel(), broker.target(), 1, 1 << 20, 1, 1 << 20));
        physical.openTargetReady(state.channel());
        final var signer =
                new TargetPublishOutcomeMutationFactory(1, state.keys().getPrivate(), at -> guard.run());
        final var io = new ThreadPoolExecutor(
                1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4), new ThreadPoolExecutor.AbortPolicy());
        try (var bounded = new BoundedDestinationPublishAdapter(
                broker.adapter(state.channel()), physical, TargetBaselinePublicationRealKafkaTest.workClasses(), io)) {
            final var verified = new AtomicReference<Verified>();
            // Run the one completion on the Store owner's thread, outside the producer's callback.
            final var completion = new CompletableFuture<Runnable>();
            final var sender = new TargetOrdinaryPublishExecutor(
                    bounded,
                    state.artifacts(),
                    state::currentApplied,
                    request -> {
                        guard.run();
                        state.requireCurrent(request);
                        return null;
                    },
                    (request, result) -> {
                        guard.run();
                        state.requireCurrent(request);
                        assertEquals(DestinationPublishResult.Disposition.PUBLISHED, result.disposition());
                        assertEquals(StableCode.OK, result.stableCode());
                        try {
                            broker.requirePublished(request, result);
                        } catch (Exception failure) {
                            throw new IllegalStateException("independent K1 destination read failed", failure);
                        }
                        final var context = context(applied.body(), retry, state.retryUntil(), result);
                        assertTrue(verified.compareAndSet(null, new Verified(result, context)));
                        return context;
                    },
                    signer,
                    signed -> {
                        guard.run();
                        applied.requireSame(state.currentApplied());
                        final var original = verified.get();
                        final var key = state.keys().getPublic();
                        assertTrue(signed.verifySignature(key));
                        original.requireSigned(signed, applied.body(), retry);
                        final KafkaSourcePosition at;
                        try {
                            at = broker.appendRecovery(signed, guard);
                        } catch (Exception failure) {
                            throw new IllegalStateException("successor K1 Outcome append failed", failure);
                        }
                        assertEquals(6, at.offset());
                        assertTrue(state.admissionSource().sameSourceIdentity(at));
                        guard.run();
                        final var outcomes = new TargetPublishOutcomeStore(backend, scope, lineage, 16, 1, 1);
                        final var prepared = outcomes.prepareFirst(
                                budget(), signed, at, original.authority(applied, retry, key, scope, signed, at));
                        final var result = outcomes.commit(prepared, (metadata, actualScope, mutation) -> {
                            assertEquals(scope, actualScope);
                            assertArrayEquals(claim.storeIncarnation(), metadata.storeIncarnation());
                            assertArrayEquals(store.metadata().dbIdentity(), metadata.dbIdentity());
                            final var stamp = mutation.quota().counters().mutation();
                            assertEquals(at, stamp.source());
                            assertArrayEquals(Bytes.sha256(signed.canonicalEnvelope()), stamp.mutationDigest());
                            return new TargetStoreBackend.CommitGuard() {
                                public void requireCurrent() {
                                    guard.run();
                                }

                                public void close() {}
                            };
                        });
                        assertEquals(ApplyStatus.APPLIED, result.applyStatus());
                        assertEquals(StableCode.OK, result.stableCode());
                        assertSystemResult(store, signed, at);
                        requirePublished(store, applied, at);
                        shadow.accept(signed, at);
                    },
                    completion::complete);
            final var submitted = sender.submit(payload, resolved);
            completion.get(60, TimeUnit.SECONDS).run();
            if (submitted.failure().isPresent()) {
                throw new IllegalStateException(
                        "K1 Outcome handoff failed", submitted.failure().orElseThrow());
            }
            assertTrue(submitted.handedOff());
            assertSame(verified.get().result(), submitted.result().orElseThrow());
            outcome = submitted.mutation().orElseThrow();
        } finally {
            signer.invalidate();
            io.shutdown();
            assertTrue(io.awaitTermination(30, TimeUnit.SECONDS), "K1 publication I/O did not exit");
        }
        assertEquals(0, physical.workerSnapshot().activeRequests());
        assertEquals(0, physical.workerSnapshot().activeBytes());
        return outcome;
    }

    private static OutcomeContext context(
            TargetPublishAdmissionBody body,
            RetryPolicySemantic retry,
            long retryUntil,
            DestinationPublishResult result) {
        final var observed = clock(Math.max(System.currentTimeMillis(), result.brokerPersistenceTimeEpochMs()));
        final long first = body.decisionTime().latestEpochMs();
        final long deadline =
                Math.min(body.publication().expireAtEpochMs(), Math.addExact(first, retry.maxRetryDurationMs()));
        final byte[] decision = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.uint32(out, 1, 1);
            CanonicalProtobuf.bytes(out, 2, retry.ref().canonicalBytes());
            CanonicalProtobuf.uint32(out, 3, body.attemptNo());
            CanonicalProtobuf.int64(out, 4, first);
            CanonicalProtobuf.int64(out, 5, deadline);
            CanonicalProtobuf.uint32(out, 7, 1);
            CanonicalProtobuf.uint32(out, 8, result.stableCode().wireValue());
            CanonicalProtobuf.uint32(out, 9, RetryJitter.MESSAGE_PUBLISH);
        });
        return new OutcomeContext(retryUntil, 0, body.outcomeTransfer(), observed, decision);
    }

    private record Verified(DestinationPublishResult result, OutcomeContext context) {
        void requireSigned(SystemMutation signed, TargetPublishAdmissionBody admission, RetryPolicySemantic retry) {
            final var body = PublishOutcomeBody.decode(signed.canonicalBody());
            assertArrayEquals(result.evidence(), body.evidence());
            assertArrayEquals(admission.publishAttemptId(), body.publishAttemptId());
            assertArrayEquals(context.transfer(), body.transfer());
            assertArrayEquals(context.retryDecision(), body.retryDecision().canonicalBytes());
            assertEquals(context.observedAt(), body.observedAt());
            TargetPublishOutcomeVerifier.requireHistoricalRetryWindow(admission, admission, retry, body);
        }

        TargetPublishOutcomeVerifier.Authority authority(
                TargetPublishAdmissionStore.Applied applied,
                RetryPolicySemantic retry,
                PublicKey key,
                TargetQuotaScope scope,
                SystemMutation signed,
                KafkaSourcePosition at) {
            return (actual, writer, image, source) -> {
                assertEquals(scope, actual);
                assertEquals(applied.body().owner(), writer.asOwnerIdentity());
                assertEquals(signed, image);
                assertEquals(at, source);
                return new TargetPublishOutcomeVerifier.Authorization(
                        key,
                        ProtocolTuple.currentSystemMutation(),
                        applied.body().owner(),
                        1,
                        1_000,
                        30_000,
                        (s, w, p, observation) -> context.observedAt().equals(observation) && at.equals(p),
                        new TargetPublishOutcomeVerifier.RetryContext(applied.image(), applied.image(), retry),
                        new TargetPublishOutcomeVerifier.EvidenceContext(
                                applied.image(), (publication, evidence, admissionAt, outcomeAt) -> {
                                    assertEquals(applied.source(), admissionAt);
                                    assertEquals(at, outcomeAt);
                                    assertArrayEquals(
                                            applied.body().publication().canonicalBytes(),
                                            publication.canonicalBytes());
                                    assertArrayEquals(result.evidence(), evidence.canonicalBytes());
                                    evidence.requireOrdinaryTargetPublishedBinding(publication);
                                }));
            };
        }
    }

    private static void requirePublished(
            ShardStore store, TargetPublishAdmissionStore.Applied applied, KafkaSourcePosition at) {
        assertEquals(at, store.appliedShardLogPosition());
        final var messageKey = applied.message().encodedKey();
        final var message = TargetMessageRecord.decodeForStore(
                messageKey,
                TargetValueEnvelope.decode(store.get(ColumnFamily.ID, messageKey), TargetMessageRecord.VALUE_TYPE)
                        .payload(),
                at.shardId());
        assertEquals(GenerationAggregateState.PUBLISHED, message.aggregateState());
        assertEquals(CurrentSendWorkKind.NONE, message.runtime().currentWorkKind());
        assertTrue(message.runtime().attemptObligations().isEmpty());
        final var key = Bytes.concat(
                new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT},
                applied.body().publishAttemptId());
        final var attempt = TargetQuotaAttemptBudget.decodeForStore(
                key,
                TargetValueEnvelope.decode(store.get(ColumnFamily.META, key), TargetQuotaAttemptBudget.VALUE_TYPE)
                        .payload(),
                at.shardId());
        assertEquals(TargetQuotaAttemptBudget.Phase.RESOLVED_AWAITING_FLOOR, attempt.phase());
        assertEquals(at, attempt.resolvedAt().source());
        assertArrayEquals(applied.image().mutationHash(), attempt.admissionDigest());
        assertEquals(applied.body().commitment(), attempt.commitment());
        assertEquals(0, attempt.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertEquals(0, attempt.effectiveCharge().amount(CapacityDimension.INFLIGHT_BYTES));
    }
}
