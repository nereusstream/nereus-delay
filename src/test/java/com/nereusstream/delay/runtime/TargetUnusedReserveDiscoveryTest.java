package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.assertSystemResult;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.clock;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.vector;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.guard;
import static com.nereusstream.delay.runtime.TargetPublishOutcomeStore.hasKafkaRecoveryObligation;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.DestinationPublishResult;
import com.nereusstream.delay.adapter.PulsarAttemptJournal;
import com.nereusstream.delay.adapter.PulsarJournalResource;
import com.nereusstream.delay.adapter.PulsarPreparedRecordFactory;
import com.nereusstream.delay.adapter.TargetOrdinaryPublishRequest;
import com.nereusstream.delay.ownership.TargetPublishOutcomeMutationFactory;
import com.nereusstream.delay.ownership.TargetSourceAuthorityPreparation;
import com.nereusstream.delay.ownership.TargetTimeFenceMutationFactory;
import com.nereusstream.delay.ownership.TargetWorkerHostTestBridge;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.ChannelKind;
import com.nereusstream.delay.protocol.EvidenceVerificationStatus;
import com.nereusstream.delay.protocol.ExternalDeliveryIdentity;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PayloadForPublish;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.PublishEvidenceKind;
import com.nereusstream.delay.protocol.PulsarSourceLock;
import com.nereusstream.delay.protocol.ResolvedPayload;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetDispatchCompatibility;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.protocol.TargetQuotaUsage;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.KeyCodec;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier.UnusedReserveWriter;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TargetUnusedReserveDiscoveryTest {
    @TempDir
    Path directory;

    @Test
    void k2RecoveryMatchesOnlyTheObligationForThePersistedOutcomePhase() throws Exception {
        final var source = new OrderedSource(new TargetProtocolStoreTestFixture().origin);
        final var physical = CanonicalTargetPartition.decode(vector("target-compatibility", "kafka.target"));
        final var artifacts = ArtifactGenerationSet.current(1, PulsarSourceLock.digest(), bytes(32, 0x76));
        try (var state = TargetBaselinePublicationFixture.open(directory, physical, artifacts, source)) {
            final long due = state.deliverAtEpochMs();
            source.notBefore(due);
            final var applied = state.admit(due);
            final var admitted = applied.body().obligation();
            final var before = state.message().runtime();
            final var admittedBudget = state.attemptBudget();
            assertEquals(TargetQuotaAttemptBudget.Phase.ADMITTED, admittedBudget.phase());
            assertEquals(List.of(admitted), before.attemptObligations());
            assertTrue(hasKafkaRecoveryObligation(before, admitted, admittedBudget.phase()));

            final var payload = applied.message().inlinePayload();
            final var request = TargetOrdinaryPublishRequest.fromApplied(
                    applied, PayloadForPublish.inline(payload), ResolvedPayload.of(payload), artifacts);
            final var unknown = DestinationPublishResult.unknown(StableCode.DESTINATION_OUTCOME_UNKNOWN, null);
            final var outcome = new TargetPublishOutcomeMutationFactory(
                            1, state.fixture().keys.getPrivate())
                    .create(applied, unknown, state.outcomeContext(request, unknown));
            assertEquals(
                    ApplyStatus.APPLIED, state.applyOutcome(outcome, unknown).applyStatus());
            assertSystemResult(state.store(), outcome, state.outcomeSource(), unknown.stableCode());

            final var after = state.message().runtime();
            final var unknownBudget = state.attemptBudget();
            assertEquals(TargetQuotaAttemptBudget.Phase.UNKNOWN, unknownBudget.phase());
            assertFalse(after.attemptObligations().contains(admitted));
            assertEquals(List.of(admitted.uncertain()), after.attemptObligations());
            assertTrue(hasKafkaRecoveryObligation(after, admitted, unknownBudget.phase()));
            assertFalse(hasKafkaRecoveryObligation(after, admitted, admittedBudget.phase()));
            assertFalse(hasKafkaRecoveryObligation(before, admitted, unknownBudget.phase()));
            final var otherAttempt = bytes(32, 0x77);
            final var other = new AttemptObligationRef(
                    otherAttempt,
                    admitted.generation(),
                    AttemptLedgerState.PUBLISHING,
                    KeyCodec.inflight((byte) 2, admitted.ownerEpoch(), otherAttempt));
            final var otherOwner = new AttemptObligationRef(
                    admitted.publishAttemptId(),
                    admitted.generation(),
                    AttemptLedgerState.PUBLISHING,
                    KeyCodec.inflight((byte) 2, admitted.ownerEpoch() + 1, admitted.publishAttemptId()));
            final var otherGeneration = new AttemptObligationRef(
                    admitted.publishAttemptId(),
                    admitted.generation() + 1,
                    AttemptLedgerState.PUBLISHING,
                    admitted.encodedInflightKey());
            assertFalse(hasKafkaRecoveryObligation(after, other, unknownBudget.phase()));
            assertFalse(hasKafkaRecoveryObligation(after, otherOwner, unknownBudget.phase()));
            assertFalse(hasKafkaRecoveryObligation(after, otherGeneration, unknownBudget.phase()));
        }
    }

    @Test
    void managedRecoveryAdvancesPastAnUnfinishedJournalAndRevisitsItAtTheSameSourceCut() throws Exception {
        final long retryUntil = System.currentTimeMillis() + 240_000;
        final var fixture = new TargetProtocolStoreTestFixture(retryUntil, retryUntil);
        final var source = new OrderedSource(fixture.origin);
        final var config = ShardStoreConfig.defaults(directory);
        final var physical = CanonicalTargetPartition.decode(vector("target-compatibility", "pulsar.target"));
        final var managed = TargetDispatchCompatibility.decode(
                        vector("target-compatibility", "pulsar.journal.dispatch"))
                .capability();
        final var artifacts = ArtifactGenerationSet.current(1, PulsarSourceLock.digest(), bytes(32, 0x74));
        try (var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var store = ShardStore.createTarget(config, fixture.scope.shard(), resources);
                var io = new ThreadPoolExecutor(
                        1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(1), new ThreadPoolExecutor.AbortPolicy())) {
            final var shard = TargetBaselinePublicationFixture.openShard(store, fixture, source, null);
            final var first = TargetBaselinePublicationFixture.onShard(
                    store,
                    fixture,
                    shard,
                    physical,
                    artifacts,
                    source,
                    managed,
                    queueSeed(fixture, 0x60, 1),
                    "first",
                    0x63);
            final var second = TargetBaselinePublicationFixture.onShard(
                    store,
                    fixture,
                    shard,
                    new CanonicalTargetPartition(physical.resource(), physical.physicalPartition() + 1),
                    artifacts,
                    source,
                    managed,
                    queueSeed(fixture, 0x64, 3),
                    "second",
                    0x67);
            final long due = Math.max(first.deliverAtEpochMs(), second.deliverAtEpochMs());
            source.notBefore(due);
            final var entries = new AtomicLong();
            final var journal = PulsarAttemptJournal.forTargets(
                    fixture.scope.shard(),
                    // Only the Journal append port and Source positions are controlled in this Store test.
                    request -> new PulsarAttemptJournal.JournalPosition(1, entries.getAndIncrement(), 0, 1, due),
                    new PulsarJournalResource(
                            "managed-recovery-test",
                            bytes(32, 0x75),
                            "persistent://public/default/managed-recovery-test",
                            1,
                            fixture.scope.shard().partition()),
                    16,
                    1 << 20);
            final var firstMapping = ownershipStarted(first, due, journal);
            final var secondMapping = ownershipStarted(second, due, journal);
            final TargetStoreBackend.ReadAuthority read = (metadata, scope) -> guard();
            final var discovery = new TargetPublishRecoveryDiscovery(shard.backend(), fixture.scope, fixture.lineage);
            final long before = store.latestSequenceNumber();
            final var cut = store.appliedShardLogPosition();
            final var page = discovery.scanPulsarUnknown(budget(), null, 1, read);
            final var earlier = page.entries().getFirst();
            final var laterPage = discovery.scanPulsarUnknown(budget(), page.continuation(), 1, read);
            final var later = laterPage.entries().getFirst();
            final boolean firstIsEarlier = Arrays.equals(
                    firstMapping.publishAttemptId(), earlier.attempt().publishAttemptId());
            final var unfinished = firstIsEarlier ? firstMapping : secondMapping;
            final var published = firstIsEarlier ? secondMapping : firstMapping;
            journal.markPublished(published);
            assertTrue(TargetWorkerHostTestBridge.preparePulsarRecovery(
                            journal,
                            () -> assertEquals(cut, store.appliedShardLogPosition()),
                            (selected, mapping) -> {
                                throw new AssertionError("unfinished Journal must not load history");
                            },
                            io,
                            earlier,
                            image -> {
                                throw new AssertionError("unfinished Journal must not load UNKNOWN");
                            },
                            image -> {
                                throw new AssertionError("unfinished Journal has no proposal");
                            },
                            () -> assertFalse(store.isClosed()))
                    .get(5, TimeUnit.SECONDS)
                    .isEmpty());
            assertHistoryReached(journal, published, later, io, store);
            assertTrue(discovery
                    .scanPulsarUnknown(budget(), laterPage.continuation(), 1, read)
                    .complete());

            journal.markPublished(unfinished);
            final var revisited = discovery
                    .scanPulsarUnknown(budget(), null, 1, read)
                    .entries()
                    .getFirst();
            assertArrayEquals(earlier.envelopeDigest(), revisited.envelopeDigest());
            assertHistoryReached(journal, unfinished, revisited, io, store);
            assertEquals(before, store.latestSequenceNumber());
            assertEquals(cut, store.appliedShardLogPosition());
            assertEquals(
                    TargetQuotaAttemptBudget.Phase.UNKNOWN,
                    first.attemptBudget().phase());
            assertEquals(
                    TargetQuotaAttemptBudget.Phase.UNKNOWN,
                    second.attemptBudget().phase());
        }
    }

    private static PulsarAttemptJournal.Mapping ownershipStarted(
            TargetBaselinePublicationFixture state, long due, PulsarAttemptJournal journal) throws Exception {
        final var applied = state.admit(due);
        final var payload = applied.message().inlinePayload();
        final var request = TargetOrdinaryPublishRequest.fromApplied(
                applied, PayloadForPublish.inline(payload), ResolvedPayload.of(payload), state.artifacts());
        final var publication = request.publication();
        final var mapping = journal.appendOrReuseCurrent(
                        PulsarAttemptJournal.ProducerKey.target(publication.channel(), publication.physical()),
                        PulsarPreparedRecordFactory.targetJournalIdentity(
                                publication,
                                applied.message(),
                                PayloadForPublish.inline(payload),
                                state.admissionSource()))
                .record()
                .mapping();
        journal.markOwnershipStarted(mapping);
        final var result = DestinationPublishResult.unknown(StableCode.DESTINATION_OUTCOME_UNKNOWN, null);
        final var outcome = new TargetPublishOutcomeMutationFactory(
                        1, state.fixture().keys.getPrivate())
                .create(applied, result, state.outcomeContext(request, result));
        assertEquals(ApplyStatus.APPLIED, state.applyOutcome(outcome, result).applyStatus());
        return mapping;
    }

    private static void assertHistoryReached(
            PulsarAttemptJournal journal,
            PulsarAttemptJournal.Mapping mapping,
            TargetPublishRecoveryDiscovery.Reference reference,
            ThreadPoolExecutor io,
            ShardStore store) {
        final var unavailable = new IllegalStateException("this local Journal fixture has no SERVICE authority");
        final var failure =
                assertThrows(ExecutionException.class, () -> TargetWorkerHostTestBridge.preparePulsarRecovery(
                                journal,
                                () -> assertFalse(store.isClosed()),
                                (selected, actual) -> {
                                    assertArrayEquals(
                                            mapping.publishAttemptId(),
                                            selected.attempt().publishAttemptId());
                                    assertArrayEquals(mapping.canonicalBytes(), actual.canonicalBytes());
                                    throw unavailable;
                                },
                                io,
                                reference,
                                image -> {
                                    throw new AssertionError("unavailable SERVICE history must not reach the Store");
                                },
                                image -> {
                                    throw new AssertionError("unavailable SERVICE history has no proposal");
                                },
                                () -> assertFalse(store.isClosed()))
                        .get(5, TimeUnit.SECONDS));
        assertEquals(unavailable, failure.getCause());
    }

    @Test
    void completedManagedAttemptCannotBlockBaselineDiscovery() throws Exception {
        final long retryUntil = System.currentTimeMillis() + 240_000;
        final var fixture = new TargetProtocolStoreTestFixture(retryUntil, retryUntil);
        final var source = new OrderedSource(fixture.origin);
        final var config = ShardStoreConfig.defaults(directory);
        final var managedTarget = CanonicalTargetPartition.decode(vector("target-compatibility", "pulsar.target"));
        final var baselineTarget =
                new CanonicalTargetPartition(managedTarget.resource(), managedTarget.physicalPartition() + 1);
        final var managedDelivery = TargetDispatchCompatibility.decode(
                        vector("target-compatibility", "pulsar.journal.dispatch"))
                .capability();
        final var artifacts = ArtifactGenerationSet.current(1, PulsarSourceLock.digest(), bytes(32, 0x74));
        try (var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var store = ShardStore.createTarget(config, fixture.scope.shard(), resources)) {
            final var shard = TargetBaselinePublicationFixture.openShard(store, fixture, source, null);
            final var managed = TargetBaselinePublicationFixture.onShard(
                    store,
                    fixture,
                    shard,
                    managedTarget,
                    artifacts,
                    source,
                    managedDelivery,
                    queueSeed(fixture, 0x60, 1),
                    "managed",
                    0x63);
            final var baseline = TargetBaselinePublicationFixture.onShard(
                    store,
                    fixture,
                    shard,
                    baselineTarget,
                    artifacts,
                    source,
                    null,
                    queueSeed(fixture, 0x64, 3),
                    "baseline",
                    0x67);
            final long due = Math.max(managed.deliverAtEpochMs(), baseline.deliverAtEpochMs());
            source.notBefore(due);
            final var managedWriter = publish(managed, due, ChannelKind.PULSAR_DEDUP_PRODUCER);
            final var baselineWriter = publish(baseline, due, ChannelKind.BASELINE_PRODUCER);
            final TargetStoreBackend.ReadAuthority read = (metadata, scope) -> guard();
            final var discovery = new TargetResourceReclaimDiscovery(shard.backend(), fixture.scope, fixture.lineage);
            assertTrue(discovery.scan(budget(), null, 2, read).candidates().isEmpty());

            applyFence(fixture, shard.backend(), store, source, retryUntil);
            final var before = store.operationStatistics();
            final long rocksSequence = store.latestSequenceNumber();
            final long shardSequence = store.shardMutationSequence();
            final var frontier = store.appliedShardLogPosition();

            final var denied = assertThrows(
                    TargetSourceAuthorityPreparation.InputUnavailable.class,
                    () -> TargetResourceReclaimStore.requireUnusedReserveWriter(
                            managedWriter.expected(), managedWriter));
            assertTrue(denied.getMessage().contains("ordinary BASELINE logical-writer closure"));
            TargetResourceReclaimStore.requireUnusedReserveWriter(baselineWriter.expected(), baselineWriter);

            final var exhausted =
                    discovery.scan(new BoundedReadBudget(1, 1 << 20, 1_000_000_000, () -> 0), null, 2, read);
            assertEquals(TargetResourceReclaimDiscovery.Stop.READ_BUDGET, exhausted.stop());
            assertTrue(exhausted.candidates().isEmpty());
            final var pages = new ArrayList<TargetResourceReclaimDiscovery.Page>();
            var cursor = exhausted.continuation();
            for (int turn = 0; turn < 3; turn++) {
                final var page = discovery.scan(budget(), cursor, 2, read);
                pages.add(page);
                if (page.complete()) {
                    break;
                }
                cursor = page.continuation();
            }
            assertEquals(
                    List.of(1, 1, 0),
                    pages.stream().map(page -> page.candidates().size()).toList(),
                    "autonomous maintenance must get the two writers on separate turns");
            assertTrue(pages.getLast().complete());
            int serviceable = 0;
            for (var page : pages.subList(0, 2)) {
                assertFalse(page.complete());
                final var candidate = page.candidates().getFirst();
                final boolean ordinary = Arrays.equals(
                        candidate.expected().publishAttemptId(),
                        baselineWriter.expected().publishAttemptId());
                final var writer = ordinary ? baselineWriter : managedWriter;
                assertArrayEquals(
                        writer.expected().canonicalBytes(), candidate.expected().canonicalBytes());
                assertEquals(
                        writer.admissionSource(),
                        candidate.admission().mutation().source());
                assertEquals(
                        writer.outcomeSource(), candidate.outcome().mutation().source());
                assertArrayEquals(
                        writer.admission().mutationHash(), candidate.expected().admissionDigest());
                if (ordinary) {
                    TargetResourceReclaimStore.requireUnusedReserveWriter(candidate.expected(), writer);
                    serviceable++;
                } else {
                    final var failure = assertThrows(
                            TargetSourceAuthorityPreparation.InputUnavailable.class,
                            () -> TargetResourceReclaimStore.requireUnusedReserveWriter(candidate.expected(), writer));
                    assertEquals(denied.getMessage(), failure.getMessage());
                }
            }
            assertEquals(1, serviceable);
            assertArrayEquals(
                    pages.getFirst().candidates().getFirst().expected().key(),
                    discovery
                            .scan(budget(), null, 2, read)
                            .candidates()
                            .getFirst()
                            .expected()
                            .key());
            assertArrayEquals(
                    managedWriter.expected().canonicalBytes(),
                    managed.attemptBudget().canonicalBytes());
            assertArrayEquals(
                    baselineWriter.expected().canonicalBytes(),
                    baseline.attemptBudget().canonicalBytes());
            assertEquals(rocksSequence, store.latestSequenceNumber());
            assertEquals(shardSequence, store.shardMutationSequence());
            assertEquals(frontier, store.appliedShardLogPosition());
            assertEquals(before.nativeWriteCalls(), store.operationStatistics().nativeWriteCalls());
            assertEquals(
                    before.successfulWriteCalls(), store.operationStatistics().successfulWriteCalls());
        }
    }

    private static TargetBaselinePublicationFixture.QueueSeed queueSeed(
            TargetProtocolStoreTestFixture fixture, int seed, long suffix) {
        final long[] amounts = fixture.rootRequest.next().limit().resources().amounts();
        for (int i = 0; i < amounts.length; i++) {
            amounts[i] = i < 15 ? amounts[i] / 2 : 0;
        }
        return new TargetBaselinePublicationFixture.QueueSeed(
                new TargetQuotaUsage(new CapacityVector(amounts), 1, 4, 4, 4),
                bytes(32, seed),
                bytes(32, seed + 1),
                bytes(32, seed + 2),
                suffix);
    }

    private static UnusedReserveWriter publish(TargetBaselinePublicationFixture state, long due, ChannelKind channel)
            throws Exception {
        final var applied = state.admit(due);
        final var payload = applied.message().inlinePayload();
        final var request = TargetOrdinaryPublishRequest.fromApplied(
                applied, PayloadForPublish.inline(payload), ResolvedPayload.of(payload), state.artifacts());
        final var publication = request.publication();
        assertEquals(channel, publication.channel().context().kind());
        // Component fixture for the original destination evidence port. No Broker or Journal runs here.
        final var evidence = PublishEvidence.create(
                PublishEvidenceKind.PULSAR_SEND_ACK,
                EvidenceVerificationStatus.VERIFIED_PUBLISHED,
                CanonicalProtobuf.message(out -> {
                    CanonicalProtobuf.bytes(
                            out, 1, publication.physical().resource().canonicalBytes());
                    CanonicalProtobuf.uint32(out, 2, publication.physical().physicalPartition());
                    CanonicalProtobuf.uint64(out, 3, 1);
                    CanonicalProtobuf.uint64(out, 4, 2);
                    CanonicalProtobuf.uint32(out, 5, 0);
                    CanonicalProtobuf.uint64(out, 6, publication.deliverAtEpochMs());
                    CanonicalProtobuf.bytes(out, 7, bytes(32, 0x71));
                    CanonicalProtobuf.uint64(out, 8, 1);
                    CanonicalProtobuf.bytes(
                            out,
                            9,
                            ExternalDeliveryIdentity.publishAttempt(publication.publishAttemptId())
                                    .canonicalBytes());
                    CanonicalProtobuf.bytes(out, 10, publication.preparedPublishHash());
                    CanonicalProtobuf.bytes(out, 11, bytes(32, 0x72));
                }));
        final var response = DestinationPublishResult.published(
                publication.physical().resource(),
                Math.toIntExact(publication.physical().physicalPartition()),
                publication.publishAttemptId(),
                due,
                evidence.canonicalBytes());
        final var keys = state.fixture().keys;
        final var outcome = new TargetPublishOutcomeMutationFactory(1, keys.getPrivate())
                .create(applied, response, state.outcomeContext(request, response));
        assertTrue(state.admission().verifySignature(keys.getPublic()));
        assertTrue(outcome.verifySignature(keys.getPublic()));
        assertEquals(ApplyStatus.APPLIED, state.applyOutcome(outcome, response).applyStatus());
        final var expected = state.attemptBudget();
        assertEquals(TargetQuotaAttemptBudget.Phase.RESOLVED_AWAITING_FLOOR, expected.phase());
        assertEquals(0, expected.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertTrue(expected.effectiveCharge().amount(CapacityDimension.RESULT_BYTES)
                > expected.allocated().amount(CapacityDimension.RESULT_BYTES));
        return new UnusedReserveWriter(
                expected, state.admission(), state.admissionSource(), outcome, state.outcomeSource());
    }

    private static void applyFence(
            TargetProtocolStoreTestFixture fixture,
            TargetStoreBackend backend,
            ShardStore store,
            OrderedSource source,
            long closeThrough)
            throws Exception {
        final var proof = clock(closeThrough + 10);
        source.notBefore(proof.latestEpochMs());
        final byte[] writer = bytes(32, 0x70);
        final var fence = new TargetTimeFenceMutationFactory(writer, 1, 1, fixture.keys.getPrivate(), 1 << 20)
                .prepare(fixture.scope.shard(), closeThrough, closeThrough + 1000, proof, 5, 10)
                .mutation();
        final var at = source.append(fence);
        final var fences = new TargetTimeFenceStore(backend, fixture.scope, fixture.lineage, 16, 1);
        final var prepared = fences.prepareFirst(budget(), fence, at, (scope, author, input, position) -> {
            assertEquals(fixture.scope, scope);
            assertArrayEquals(writer, author.first());
            assertArrayEquals(fence.canonicalEnvelope(), input.canonicalEnvelope());
            assertEquals(at, position);
            return new TargetTimeFenceVerifier.Authorization(
                    fixture.keys.getPublic(),
                    5,
                    10,
                    (s, w, p, e) -> s.equals(scope) && w.equals(author) && p.equals(at) && e.equals(proof));
        });
        assertEquals(
                StableCode.OK, fences.commit(prepared, (a, b, c) -> guard()).stableCode());
        assertSystemResult(store, fence, at);
        assertEquals(
                closeThrough,
                backend.guardedRead(
                        budget(), TargetStoreBackend.Reader::closedIngressDeadlineThrough, (a, b) -> guard()));
    }

    private static final class OrderedSource implements TargetBaselinePublicationFixture.Source {
        private KafkaSourcePosition frontier;
        private long earliest;

        private OrderedSource(KafkaSourcePosition position) {
            frontier = position;
        }

        void notBefore(long epochMs) {
            earliest = Math.max(earliest, epochMs);
        }

        @Override
        public KafkaSourcePosition append(SystemMutation mutation) {
            return next();
        }

        @Override
        public KafkaSourcePosition append(PreparedCommand command) {
            return next();
        }

        private KafkaSourcePosition next() {
            frontier = TargetProtocolStoreTestFixture.source(
                    frontier, frontier.offset() + 1, Math.max(earliest, System.currentTimeMillis()));
            return frontier;
        }
    }
}
