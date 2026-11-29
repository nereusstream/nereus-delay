package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.requireCurrent;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.DestinationPublishAdapter;
import com.nereusstream.delay.adapter.DestinationPublishResult;
import com.nereusstream.delay.ownership.LocalBrokerMtlsResolver;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.TargetChannelIdentity;
import com.nereusstream.delay.protocol.TargetKafkaReceiptBinding;
import com.nereusstream.delay.protocol.TargetKafkaReceiptSlot;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetReceiptReader;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetTransactionalFactory;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetTransactionalTransport;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** K2 first delivery under the live, exact Source Owner; all business and receipt writes use the actual SDK. */
final class TargetKafkaReceiptV6Transaction {
    private TargetKafkaReceiptV6Transaction() {}

    static void verify(
            OxiaSyncTargetKafkaReceiptProtectionCatalog catalog,
            TargetKafkaReceiptMtlsFixture.Active active,
            TargetBaselinePublicationFixture state,
            TargetKafkaK2CredentialFixture credential,
            OxiaOwnerLeaseStore leases,
            OwnerLease lease,
            TargetExternalEvidenceStore.Adoption adopted,
            TargetBaselineKafkaBroker broker,
            ThreadPoolExecutor io,
            boolean settle)
            throws Exception {
        final var mapping = adopted.mapping();
        final var admitted = state.currentApplied();
        final var anchor = catalog.requireAnchor(active.protection(), active.binding());
        final Runnable owner = () -> {
            requireCurrent(leases, lease);
            assertTrue(lease.matchesTargetPublishOwner(state.owner()));
            assertEquals(lease.ownerEpoch(), state.store().runtimeMetadata().lastOpenedOwnerEpoch());
        };
        final TargetStoreBackend.ReadAuthority reads = (metadata, scope) -> {
            owner.run();
            assertEquals(state.fixture().scope, scope);
            assertArrayEquals(admitted.body().storeIncarnation(), metadata.storeIncarnation());
            return TargetNativeRecoveryRealKafkaTest.leaseGuard(leases, lease, state.store(), true);
        };
        final var outcomeStore = new TargetPublishOutcomeStore(
                state.backend(), state.fixture().scope, state.fixture().lineage, 16, 1, 1);
        final var original = outcomeStore.readKafkaRecoveryPending(budget(), state.admission(), mapping, reads);
        assertEquals(TargetQuotaAttemptBudget.Phase.ADMITTED, original.phase());
        final KafkaClientArtifactTargetReceiptReader.Protection protection = (requested, next) -> {
            owner.run();
            assertArrayEquals(mapping.canonicalBytes(), requested.canonicalBytes());
            assertTrue(next >= active.binding().scanStartOffset());
            credential.requireCurrent(state.channel());
            final var current = catalog.requireAnchor(active.protection(), active.binding());
            assertArrayEquals(anchor.canonicalBytes(), current.canonicalBytes());
            catalog.requirePrepared(active.protection(), current, state.admission());
            final var pending = outcomeStore.readKafkaRecoveryPending(budget(), state.admission(), requested, reads);
            original.requireContinuation(pending);
            owner.run();
        };
        final byte[] expectedSdk = Bytes.sha256(Files.readAllBytes(Path.of(required("kafkaClientJar"))));
        final var activation = new KafkaClientArtifactTargetTransactionalFactory.Activation() {
            @Override
            public OwnerIdentity requireCurrent(
                    TargetChannelIdentity channel, TargetKafkaReceiptBinding receipt, byte[] actualSdk) {
                assertArrayEquals(expectedSdk, actualSdk);
                state.channel().requireExactFrozenIdentity(channel);
                assertArrayEquals(active.binding().canonicalBytes(), receipt.canonicalBytes());
                admitted.requireSame(state.currentApplied());
                protection.requireCurrent(mapping, receipt.scanStartOffset());
                return state.owner();
            }

            @Override
            public LocalBrokerMtlsResolver.Receipt credentialReceipt() {
                return credential.receipt();
            }

            @Override
            public void requireLoadedMaterial(TargetChannelIdentity channel) {
                credential.requireCurrent(channel);
            }
        };
        final Map<String, Object> client =
                Map.of("bootstrap.servers", required("kafkaBootstrap"), "enable.metrics.push", false);
        final var limits = new KafkaClientArtifactTargetTransactionalFactory.Limits(
                Duration.ofSeconds(20), Duration.ofMillis(600), 16, 1 << 20);
        final var actual = new AtomicReference<KafkaClientArtifactTargetTransactionalTransport>();
        final Callable<DestinationPublishAdapter> opening = () -> {
            final var transport = KafkaClientArtifactTargetTransactionalFactory.open(
                            client,
                            client,
                            broker.target(),
                            state.channel(),
                            active.binding(),
                            activation,
                            protection,
                            io,
                            limits)
                    .get(30, TimeUnit.SECONDS);
            actual.set(transport);
            return transport;
        };
        final TargetBaselinePublicationRealKafkaTest.PublishedRecord committed = (request, result) -> {
            if (result.disposition() != DestinationPublishResult.Disposition.PUBLISHED) {
                throw new IllegalStateException(
                        "K2 transaction did not publish",
                        actual.get().firstFailure().orElse(null));
            }
            final var observation = actual.get().requireObservation(request, result);
            broker.requireCommittedTransaction(request, observation);
        };
        final var delivered = settle
                ? TargetBaselinePublicationRealKafkaTest.deliverApplied(
                        state, broker.target(), opening, committed, owner)
                : TargetBaselinePublicationRealKafkaTest.stopBeforeSource(
                        state, broker.target(), opening, committed, owner);
        assertEquals(
                DestinationPublishResult.Disposition.PUBLISHED,
                delivered.actualResult().disposition());
        assertTrue(actual.get().closeCompleted(), "transaction producer and its reader must actually exit");
        if (!settle) {
            assertNull(state.outcome());
            assertEquals(state.admissionSource(), state.store().appliedShardLogPosition());
            assertEquals(
                    TargetQuotaAttemptBudget.Phase.ADMITTED,
                    state.attemptBudget().phase());
            final var barrier = broker.requireOriginalAndCaptureBarrier(state.admission(), state.admissionSource());
            assertEquals(state.admissionSource().offset() + 1, barrier.exclusiveOffset());
            return;
        }
        assertEquals(state.admissionSource().offset() + 1, state.outcomeSource().offset());
        assertTrue(state.outcome().verifySignature(state.fixture().keys.getPublic()));
        broker.requireOriginal(state.outcome(), state.outcomeSource());
        final var settled = state.backend()
                .guardedRead(
                        budget(),
                        reader -> {
                            final byte[] key = TargetKafkaReceiptSlot.key(state.channel());
                            return TargetKafkaReceiptSlot.decodeForStore(
                                    key,
                                    TargetValueEnvelope.decode(
                                                    reader.get(ColumnFamily.META, key),
                                                    TargetKafkaReceiptSlot.VALUE_TYPE)
                                            .payload(),
                                    state.fixture().scope.shard());
                        },
                        reads);
        assertNull(settled.pendingMappingId());
        assertEquals(mapping.logicalSequence(), settled.lastAllocatedSequence());
        assertEquals(state.outcomeSource(), settled.mutation().source());
        final var budgetAfter = state.attemptBudget();
        assertEquals(TargetQuotaAttemptBudget.Phase.RESOLVED_AWAITING_FLOOR, budgetAfter.phase());
        assertEquals(0, budgetAfter.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertEquals(0, budgetAfter.effectiveCharge().amount(CapacityDimension.INFLIGHT_BYTES));
        assertEquals(admitted.body().commitment(), budgetAfter.effectiveCharge());
        assertNull(budgetAfter.floorDigest());
        final var replays =
                new TargetSystemReplayStore(state.backend(), state.fixture().scope, state.fixture().lineage, 16, 1);
        final long nativeSequence = state.store().latestSequenceNumber();
        final var replay = replays.commit(
                replays.prepareIfPresent(budget(), state.outcome(), state.outcomeSource())
                        .orElseThrow(),
                (metadata, scope, mutation) -> {
                    throw new AssertionError("same Source position cannot write");
                },
                reads);
        assertEquals(nativeSequence, state.store().latestSequenceNumber());
        assertEquals(ApplyStatus.APPLIED, replay.applyStatus());
        assertEquals(StableCode.OK, replay.stableCode());
        System.out.printf(
                "K2 v6 transaction: one committed business and one receipt, Source %d→%d PUBLISHED, "
                        + "sequence=%d slot settled, inflight=0, retained until Floor, replay writes=0%n",
                state.admissionSource().offset(), state.outcomeSource().offset(), mapping.logicalSequence());
    }
}
