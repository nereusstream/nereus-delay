package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.assertSystemResult;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.clock;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.vector;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.guard;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.DestinationPublishResult;
import com.nereusstream.delay.adapter.TargetOrdinaryPublishRequest;
import com.nereusstream.delay.ownership.TargetPublishOutcomeMutationFactory;
import com.nereusstream.delay.ownership.TargetSourceAuthorityPreparation;
import com.nereusstream.delay.ownership.TargetTimeFenceMutationFactory;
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
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier.UnusedReserveWriter;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TargetUnusedReserveDiscoveryTest {
    @TempDir
    Path directory;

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
