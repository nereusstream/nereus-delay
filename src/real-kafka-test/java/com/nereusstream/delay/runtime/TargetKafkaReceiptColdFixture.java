package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static com.nereusstream.delay.runtime.TargetKafkaLegacyCatalogUpgradeRealTest.withManaged;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.requireCurrent;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.LocalBrokerMtlsResolver;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.OxiaSyncOwnerLeaseBackend;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.ownership.TargetCatalogRootAuthority;
import com.nereusstream.delay.ownership.TargetChannelControlMutationFactory;
import com.nereusstream.delay.ownership.TargetWorkerOwnerActivation;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.TargetChannelControlRequest;
import com.nereusstream.delay.protocol.TargetChannelIdentity;
import com.nereusstream.delay.protocol.TargetKafkaReceiptBinding;
import com.nereusstream.delay.protocol.TargetKafkaReceiptControlArtifact;
import com.nereusstream.delay.protocol.TargetKafkaReceiptManagementImage;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.SharedRocksDbResources;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import com.nereusstream.delay.transport.KafkaClientArtifactMtlsConfiguration;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetReceiptReader;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetReceiptRecovery;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetTransactionalFactory;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;

/** Cold exact receipt discovery through a new, actually fenced channel generation. */
final class TargetKafkaReceiptColdFixture {
    private TargetKafkaReceiptColdFixture() {}

    record Prior(
            TargetNativeRecoveryRealKafkaTest.Prior source,
            TargetKafkaReceiptMtlsFixture.Active active,
            TargetKafkaReceiptControlArtifact management) {}

    static void verify(
            TargetKafkaReceiptMtlsFixture tls,
            Admin setup,
            OxiaSyncOwnerLeaseBackend.ClientHandle observer,
            TargetKafkaLegacyCatalogUpgradeRealTest.ReceiptTopic receipt,
            String endpoint,
            String prefix,
            Path directory,
            TargetKafkaReceiptControlArtifact legacy,
            TargetCatalogRootAuthority catalogAuthority,
            SharedRocksDbResources operatorResources,
            ThreadPoolExecutor io,
            TargetBaselineKafkaBroker broker,
            String targetName,
            Prior prior)
            throws Exception {
        final var original = prior.source();
        final var material = original.fixture();
        final var config = ShardStoreConfig.defaults(directory.resolve("v6-shard"));
        try (var session = TargetNativeRecoveryRealKafkaTest.connect(endpoint, "default", "k2-successor", prefix);
                var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var store = ShardStore.openTarget(config, material.scope.shard(), resources)) {
            final var leases = new OxiaOwnerLeaseStore(session.backend());
            assertTrue(leases.current(material.scope.shard()).isEmpty(), "original Owner lease was still held");
            assertFalse(Arrays.equals(original.lease().sessionIdentity(), session.sessionIdentity()));
            assertEquals(original.source(), store.appliedShardLogPosition());
            assertArrayEquals(original.storeIncarnation(), store.metadata().storeIncarnation());
            final var barrier = broker.requireOriginalAndCaptureBarrier(original.admission(), original.source());
            assertEquals(original.source().offset() + 1, barrier.exclusiveOffset());
            final var assignment = new SourceAssignment(original.source().shardId(), bytes(32, 0x84), 2, barrier);
            final var acquired = leases.acquire(
                            assignment,
                            "k2-v6-successor",
                            session.sessionIdentity(),
                            System.currentTimeMillis(),
                            120_000)
                    .orElseThrow();
            final var reopened = TargetStoreBootstrap.reopen(
                    store,
                    material.scope,
                    new TargetStoreBackend.WriteLimits(128, 4 << 20),
                    budget(),
                    (metadata, scope) -> TargetNativeRecoveryRealKafkaTest.leaseGuard(leases, acquired, store, false),
                    new TargetCheckpointRootVerifier.LedgerAuditLimits(8192, 32L << 20, 32_768, 64L << 20));
            final var successor = TargetWorkerOwnerActivation.activate(
                    reopened, store, assignment, acquired, leases, System::currentTimeMillis);
            assertEquals(original.lease().ownerEpoch() + 1, successor.ownerEpoch());
            try {
                final var hold = TargetNativeRecoveryRealKafkaTest.appendRecoveryUnknown(
                        broker, store, reopened.backend(), original, leases, successor);
                final TargetStoreBackend.ReadAuthority reads = (metadata, scope) ->
                        TargetNativeRecoveryRealKafkaTest.leaseGuard(leases, successor, store, true);
                final var outcomes =
                        new TargetPublishOutcomeStore(reopened.backend(), material.scope, material.lineage, 16, 1, 1);
                final var unknown = outcomes.readKafkaUnknown(budget(), original.admission(), reads);
                assertEquals(hold.source(), unknown.unknownSource());
                final var mapping = unknown.mapping();
                final var pending = outcomes.readKafkaRecoveryPending(budget(), original.admission(), mapping, reads);
                pending.requireUnknown(unknown);
                assertEquals(
                        original.attempt().effectiveCharge(), unknown.budget().effectiveCharge());
                final var owner = TargetNativeRecoveryRealKafkaTest.identity(
                        successor, 0xbd, mapping.admission().owner().deploymentId());
                final var renewed = renew(
                        tls,
                        setup,
                        observer,
                        receipt,
                        prefix,
                        broker,
                        targetName,
                        store,
                        reopened.backend(),
                        leases,
                        successor,
                        owner,
                        reads,
                        unknown,
                        material);
                final var afterRenewal =
                        outcomes.readKafkaRecoveryPending(budget(), original.admission(), mapping, reads);
                pending.requireContinuation(afterRenewal);
                afterRenewal.requireUnknown(unknown);
                final long nativeSequence = store.latestSequenceNumber();
                final var sourceCut = (KafkaSourcePosition) store.appliedShardLogPosition();
                final var image = TargetKafkaReceiptManagementImage.decode(
                        prior.management().image());
                withManaged(endpoint, prefix + "/cold-receipt", operatorResources, io, handle -> {
                    try (var manager = tls.openManager(image, material.keys)) {
                        final var actual = TargetKafkaReceiptMtlsFixture.attached(
                                handle,
                                prefix,
                                directory,
                                legacy,
                                prior.management(),
                                material.keys,
                                catalogAuthority,
                                manager);
                        final var evidence = TargetKafkaK2RecoveryCredentialFixture.enabled()
                                ? TargetKafkaK2RecoveryCredentialFixture.observe(
                                        tls,
                                        setup,
                                        directory.resolve("recovery-sdk-budget"),
                                        actual.catalog(),
                                        prior.active(),
                                        outcomes,
                                        unknown,
                                        afterRenewal,
                                        leases,
                                        successor,
                                        owner,
                                        reads,
                                        io)
                                : observe(
                                        actual.catalog(),
                                        prior.active(),
                                        outcomes,
                                        unknown,
                                        afterRenewal,
                                        renewed,
                                        leases,
                                        successor,
                                        owner,
                                        reads,
                                        io);
                        broker.requireRecoveredTransaction(mapping, evidence);
                        return null;
                    }
                });
                final var after = outcomes.readKafkaUnknown(budget(), original.admission(), reads);
                unknown.requireSame(after);
                outcomes.readKafkaRecoveryPending(budget(), original.admission(), mapping, reads)
                        .requireUnknown(after);
                assertEquals(nativeSequence, store.latestSequenceNumber(), "cold observation cannot write the Store");
                assertEquals(sourceCut, store.appliedShardLogPosition());
                assertEquals(
                        sourceCut.offset() + 1,
                        broker.requireOriginalAndCaptureBarrier(
                                        renewed.sourceControl().mutation(), sourceCut)
                                .exclusiveOffset());
                System.out.printf(
                        "K2 cold receipt: Owner epoch=%d→%d channel generation=1→%d, "
                                + "Admission=%d UNKNOWN=%d RENEW=%d, fenced guarded observation=PUBLISHED, "
                                + "business=1 receipt=1 pending charge unchanged, observation writes=0%n",
                        original.lease().ownerEpoch(),
                        successor.ownerEpoch(),
                        renewed.credential().channel().context().channelGeneration(),
                        original.source().offset(),
                        hold.source().offset(),
                        sourceCut.offset());
            } finally {
                assertTrue(leases.release(successor));
            }
        }
    }

    private record Renewal(
            TargetKafkaK2CredentialFixture credential, TargetChannelControlMutationFactory.Prepared sourceControl) {}

    private static Renewal renew(
            TargetKafkaReceiptMtlsFixture tls,
            Admin setup,
            OxiaSyncOwnerLeaseBackend.ClientHandle observer,
            TargetKafkaLegacyCatalogUpgradeRealTest.ReceiptTopic receipt,
            String prefix,
            TargetBaselineKafkaBroker broker,
            String targetName,
            ShardStore store,
            TargetStoreBackend backend,
            OxiaOwnerLeaseStore leases,
            OwnerLease lease,
            OwnerIdentity owner,
            TargetStoreBackend.ReadAuthority reads,
            TargetPublishOutcomeStore.KafkaUnknown unknown,
            TargetProtocolStoreTestFixture material)
            throws Exception {
        final var previous = unknown.mapping().admission().channel();
        final var c = previous.context();
        final var next = new TargetChannelIdentity.Context(
                c.sourceShard(),
                c.target(),
                c.domain(),
                c.accountingIncarnation(),
                c.dispatchCompatibilityRef(),
                c.controlScopeRef(),
                c.kind(),
                c.channelSlot(),
                Math.addExact(c.channelGeneration(), 1),
                c.evidenceGeneration(),
                c.resourceGuardAttestationDigest());
        final var profile =
                TargetBaselinePublicationFixture.queueProfiles(broker.target(), c.sourceShard(), receipt.capability());
        final var credential = TargetKafkaK2CredentialFixture.open(
                tls, setup, targetName, broker.target(), next, profile.destination(), material.sourceRetryUntil);
        final var channel = credential.channel();
        PublishEvidence.requireTargetFencedChannel(previous, channel);
        final var actor = new ControlAuthorizationContext(
                material.actor.actorIdHash(),
                TargetKafkaLegacyCatalogFixture.ROLES,
                material.actor.tenantResourceScopeHash());
        final var operation = TargetBaselinePublicationFixture.prepare(
                new TargetChannelControlMutationFactory(1, material.keys.getPrivate(), 1, 1 << 20),
                material,
                actor,
                TargetChannelControlRequest.renew(channel, previous.digest(), owner),
                0x92);
        final var registrations = TargetKafkaLegacyCatalogFixture.registrations(observer, prefix);
        registrations.register(operation.control());
        assertArrayEquals(
                operation.control().canonicalBytes(),
                registrations
                        .find(operation.control().operationId())
                        .orElseThrow()
                        .canonicalBytes());
        final var at = broker.appendRecovery(operation.mutation(), () -> requireCurrent(leases, lease));
        assertEquals(((KafkaSourcePosition) unknown.unknownSource()).offset() + 1, at.offset());
        broker.requireOriginalAndCaptureBarrier(operation.mutation(), at);
        final var authority = TargetBaselinePublicationFixture.channelAuthority(
                material,
                actor,
                owner,
                broker.target(),
                profile.dispatch(),
                profile.controls(),
                profile.destination(),
                (KafkaSourcePosition) unknown.admissionSource(),
                channel);
        final var channels = new TargetChannelControlStore(backend, material.scope, material.lineage, 16, 1);
        final var applied = channels.commit(
                channels.prepareFirst(budget(), operation.control(), operation.mutation(), at, authority, owner),
                (metadata, scope, mutation) ->
                        TargetNativeRecoveryRealKafkaTest.leaseGuard(leases, lease, store, true));
        assertEquals(StableCode.OK, applied.stableCode());
        TargetBaselinePublicationFixture.assertSystemResult(store, operation.mutation(), at);
        backend.guardedRead(
                budget(),
                reader -> {
                    final var slot = TargetChannelControlVerifier.readSlot(reader, channel, material.lineage);
                    assertNotNull(slot);
                    slot.requireNewWork(channel);
                    return slot;
                },
                reads);
        return new Renewal(credential, operation);
    }

    private static PublishEvidence observe(
            OxiaSyncTargetKafkaReceiptProtectionCatalog catalog,
            TargetKafkaReceiptMtlsFixture.Active active,
            TargetPublishOutcomeStore store,
            TargetPublishOutcomeStore.KafkaUnknown unknown,
            TargetPublishOutcomeStore.KafkaRecoveryPending pending,
            Renewal renewed,
            OxiaOwnerLeaseStore leases,
            OwnerLease lease,
            OwnerIdentity owner,
            TargetStoreBackend.ReadAuthority reads,
            ThreadPoolExecutor io)
            throws Exception {
        final var mapping = unknown.mapping();
        final var channel = renewed.credential().channel();
        final KafkaClientArtifactTargetReceiptReader.Protection protection = (requested, next) -> {
            requireCurrent(leases, lease);
            assertTrue(lease.matchesTargetPublishOwner(owner));
            assertArrayEquals(mapping.canonicalBytes(), requested.canonicalBytes());
            assertTrue(next >= active.binding().scanStartOffset());
            renewed.credential().requireCurrent(channel);
            final var anchor = catalog.requireAnchor(active.protection(), active.binding());
            catalog.requirePrepared(active.protection(), anchor, unknown.admission());
            final var current = store.readKafkaRecoveryPending(budget(), unknown.admission(), mapping, reads);
            pending.requireContinuation(current);
            current.requireUnknown(unknown);
        };
        final byte[] expectedSdk = Bytes.sha256(Files.readAllBytes(Path.of(required("kafkaClientJar"))));
        final var activation = new KafkaClientArtifactTargetTransactionalFactory.Activation() {
            @Override
            public OwnerIdentity requireCurrent(
                    TargetChannelIdentity actual, TargetKafkaReceiptBinding binding, byte[] sdk) {
                assertArrayEquals(expectedSdk, sdk);
                channel.requireExactFrozenIdentity(actual);
                assertArrayEquals(active.binding().canonicalBytes(), binding.canonicalBytes());
                protection.requireCurrent(mapping, binding.scanStartOffset());
                return owner;
            }

            @Override
            public void requireAdoption(com.nereusstream.delay.protocol.TargetKafkaReceiptMapping actual) {
                protection.requireCurrent(actual, active.binding().scanStartOffset());
                catalog.adopt(pending.adoption());
            }

            @Override
            public LocalBrokerMtlsResolver.Receipt credentialReceipt() {
                return renewed.credential().receipt();
            }

            @Override
            public void requireLoadedMaterial(TargetChannelIdentity actual) {
                renewed.credential().requireCurrent(actual);
            }
        };
        final Map<String, Object> client =
                Map.of("bootstrap.servers", required("kafkaBootstrap"), "enable.metrics.push", false);
        final var limits = new KafkaClientArtifactTargetTransactionalFactory.Limits(
                Duration.ofSeconds(20), Duration.ofMillis(600), 16, 1 << 20);
        final var transport = KafkaClientArtifactTargetTransactionalFactory.reopen(
                        mapping, client, client, channel, activation, protection, io, limits)
                .get(30, TimeUnit.SECONDS);
        final PublishEvidence result;
        try (transport) {
            final var recovery = new KafkaClientArtifactTargetReceiptRecovery(
                    mapping,
                    transport,
                    KafkaClientArtifactMtlsConfiguration.apply(
                            client, renewed.credential().receipt()),
                    protection,
                    limits,
                    8);
            try (recovery) {
                assertEquals(channel, transport.fence().orElseThrow().channel());
                for (int turn = 0; turn < 8 && recovery.observation().isEmpty(); turn++) {
                    recovery.runTurn();
                }
                final var observation = recovery.observation().orElseThrow();
                result = observation.evidence();
                observation.requireCurrent(result);
                assertArrayEquals(
                        mapping.canonicalBytes(), observation.mapping().canonicalBytes());
            }
            assertTrue(recovery.closeCompleted(), "receipt reader must exit after actual positive observation");
        }
        assertTrue(transport.closeCompleted(), "fencing producer must actually exit");
        return result;
    }
}
