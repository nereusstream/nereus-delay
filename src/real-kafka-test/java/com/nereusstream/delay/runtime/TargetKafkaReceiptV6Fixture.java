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
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.OxiaSyncOwnerLeaseBackend;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.ownership.TargetCatalogRootAuthority;
import com.nereusstream.delay.ownership.TargetWorkerOwnerActivation;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.ControlOperationKind;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetKafkaReceiptControlArtifact;
import com.nereusstream.delay.protocol.TargetKafkaReceiptManagementImage;
import com.nereusstream.delay.protocol.TargetKafkaReceiptSlot;
import com.nereusstream.delay.protocol.TargetPublishAdmissionBody;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.protocol.TargetRecoveryEvidenceOwner;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.SharedRocksDbResources;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetReceiptManagement;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;

/** One actual OPEN control authorizes both the durable queue channel and its receipt protection. */
final class TargetKafkaReceiptV6Fixture {
    private TargetKafkaReceiptV6Fixture() {}

    static void verify(
            TargetKafkaReceiptMtlsFixture tls,
            Admin setup,
            OxiaSyncOwnerLeaseBackend.ClientHandle observer,
            TargetKafkaLegacyCatalogUpgradeRealTest.ReceiptTopic receipt,
            String endpoint,
            String prefix,
            Path directory,
            TargetKafkaReceiptControlArtifact legacy,
            TargetProtocolStoreTestFixture material,
            TargetCatalogRootAuthority rootAuthority,
            SharedRocksDbResources resources,
            ThreadPoolExecutor io)
            throws Exception {
        final boolean cold = "1".equals(System.getenv("NEREUS_DELAY_K2_VERIFY_COLD"));
        final String suffix = cold ? "-v6-cold" : "-v6";
        final String targetName = required("kafkaTargetTopic") + suffix;
        try (var broker = new TargetBaselineKafkaBroker(
                required("kafkaBootstrap"),
                required("kafkaSourceTopic") + suffix,
                targetName,
                material.scope.shard(),
                tls.bootstrap())) {
            final var prior = original(
                    tls,
                    setup,
                    observer,
                    receipt,
                    endpoint,
                    prefix,
                    directory,
                    legacy,
                    material,
                    rootAuthority,
                    resources,
                    io,
                    broker,
                    targetName,
                    cold);
            if (cold) {
                TargetKafkaReceiptColdFixture.verify(
                        tls,
                        setup,
                        observer,
                        receipt,
                        endpoint,
                        prefix,
                        directory,
                        legacy,
                        rootAuthority,
                        resources,
                        io,
                        broker,
                        targetName,
                        java.util.Objects.requireNonNull(prior));
            }
        }
    }

    private static TargetKafkaReceiptColdFixture.Prior original(
            TargetKafkaReceiptMtlsFixture tls,
            Admin setup,
            OxiaSyncOwnerLeaseBackend.ClientHandle observer,
            TargetKafkaLegacyCatalogUpgradeRealTest.ReceiptTopic receipt,
            String endpoint,
            String prefix,
            Path directory,
            TargetKafkaReceiptControlArtifact legacy,
            TargetProtocolStoreTestFixture material,
            TargetCatalogRootAuthority rootAuthority,
            SharedRocksDbResources resources,
            ThreadPoolExecutor io,
            TargetBaselineKafkaBroker broker,
            String targetName,
            boolean cold)
            throws Exception {
        final byte[] deployment = TargetKafkaK2RecoveryCredentialFixture.enabled()
                ? Bytes.sha256(Bytes.utf8(prefix + "/recovery-deployment"))
                : bytes(16, 0xbb);
        try (var session = TargetNativeRecoveryRealKafkaTest.connect(endpoint, "default", "k2-original", prefix)) {
            final var leases = new OxiaOwnerLeaseStore(session.backend());
            final var activated = new AtomicReference<OwnerLease>();
            final var credential = new AtomicReference<TargetKafkaK2CredentialFixture>();
            final var source = source(broker, material, leases, activated);
            try (var state = TargetBaselinePublicationFixture.open(
                    directory.resolve("v6-shard"),
                    material,
                    broker.target(),
                    TargetBaselinePublicationRealKafkaTest.artifacts(),
                    source,
                    receipt.capability(),
                    null,
                    (store, root, image, at) -> {
                        final var barrier = broker.requireOriginalAndCaptureBarrier(image, at);
                        assertEquals(at.offset() + 1, barrier.exclusiveOffset());
                        final var assignment = new SourceAssignment(at.shardId(), bytes(32, 0x83), 1, barrier);
                        final var acquired = leases.acquire(
                                        assignment,
                                        "k2-v6-original",
                                        session.sessionIdentity(),
                                        System.currentTimeMillis(),
                                        180_000)
                                .orElseThrow();
                        activated.set(TargetWorkerOwnerActivation.activate(
                                root, store, assignment, acquired, leases, System::currentTimeMillis));
                        return TargetNativeRecoveryRealKafkaTest.identity(activated.get(), 0xbc, deployment);
                    },
                    (context, profile, until) -> {
                        final var opened = TargetKafkaK2CredentialFixture.open(
                                tls, setup, targetName, broker.target(), context, profile, until);
                        credential.set(opened);
                        return opened.channel();
                    })) {
                final var lease = activated.get();
                assertTrue(lease.matchesTargetPublishOwner(state.owner()));
                final var open = state.controls().stream()
                        .filter(control -> control.registration().kind() == ControlOperationKind.CREATE_TARGET_CHANNEL)
                        .findFirst()
                        .orElseThrow();
                final var openSource = (KafkaSourcePosition) open.input().source();
                broker.requireOriginal(open.input().image(), openSource);
                TargetBaselinePublicationFixture.assertSystemResult(
                        state.store(), open.input().image(), openSource);
                TargetKafkaLegacyCatalogFixture.registrations(observer, prefix).register(open.registration());
                final var activeManagement = management(tls, receipt, legacy, broker.target(), state, open, openSource);
                final var managerImage = TargetKafkaReceiptManagementImage.decode(activeManagement.image());
                tls.prepareAdmin(setup, receipt.name());
                if (TargetKafkaK2RecoveryCredentialFixture.enabled()) {
                    TargetKafkaK2RecoveryCredentialFixture.prepare(
                            setup,
                            targetName,
                            receipt.name(),
                            state.channel().context().producerIdentity());
                }
                final var active = withManaged(
                        endpoint,
                        prefix + "/v6-establish",
                        resources,
                        io,
                        handle -> tls.establish(
                                handle,
                                prefix,
                                directory,
                                legacy,
                                activeManagement,
                                material.keys,
                                rootAuthority,
                                targetName,
                                io));
                try {
                    final var adoption = withManaged(endpoint, prefix + "/v6-adopt", resources, io, handle -> {
                        try (var manager = tls.openManager(managerImage, material.keys)) {
                            final var original = TargetKafkaReceiptMtlsFixture.attached(
                                    handle,
                                    prefix,
                                    directory,
                                    legacy,
                                    activeManagement,
                                    material.keys,
                                    rootAuthority,
                                    manager);
                            return admitAndAdopt(
                                    original.catalog(),
                                    active,
                                    state,
                                    credential.get(),
                                    leases,
                                    lease,
                                    broker,
                                    observer,
                                    prefix + "/target-kafka-receipt-storage",
                                    1);
                        }
                    });
                    return withManaged(endpoint, prefix + "/v6-observer", resources, io, handle -> {
                        try (var manager = tls.openManager(managerImage, material.keys)) {
                            final var original = TargetKafkaReceiptMtlsFixture.attached(
                                    handle,
                                    prefix,
                                    directory,
                                    legacy,
                                    activeManagement,
                                    material.keys,
                                    rootAuthority,
                                    manager);
                            final var catalog = original.catalog();
                            final var anchor = catalog.requireAnchor(active.protection(), active.binding());
                            catalog.requirePrepared(active.protection(), anchor, state.admission());
                            final var key = prefix + "/target-kafka-receipt-storage";
                            final var before = observer.client().get(key);
                            catalog.adopt(adoption);
                            final var after = observer.client().get(key);
                            assertEquals(
                                    before.version().versionId(),
                                    after.version().versionId());
                            assertArrayEquals(before.value(), after.value());
                            assertArrayEquals(
                                    active.protection().canonicalBytes(),
                                    catalog.retainedObject(
                                                    adoption.protection().exactKey(),
                                                    adoption.protection().artifactDigest())
                                            .canonicalBytes());
                            assertArrayEquals(
                                    anchor.canonicalBytes(),
                                    catalog.retainedObject(
                                                    adoption.anchor().exactKey(),
                                                    adoption.anchor().artifactDigest())
                                            .canonicalBytes());
                            System.out.printf(
                                    "K2 v6: Owner epoch=%d OPEN offset=%d Admission offset=%d sequence=%d "
                                            + "APPLIED and independent Catalog adoption replay wrote zero%n",
                                    lease.ownerEpoch(),
                                    openSource.offset(),
                                    state.admissionSource().offset(),
                                    adoption.mapping().logicalSequence());
                            TargetKafkaReceiptV6Transaction.verify(
                                    original.catalog(),
                                    active,
                                    state,
                                    credential.get(),
                                    leases,
                                    lease,
                                    adoption,
                                    broker,
                                    io,
                                    !cold);
                            if (!cold) {
                                final var checkpointHistory = TargetKafkaReceiptCheckpointFixture.enabled()
                                        ? TargetKafkaReceiptCheckpointFixture.captureFirst(state, adoption, broker)
                                        : null;
                                final var first = state.admission();
                                final var firstAt = state.admissionSource();
                                final var firstOutcome = state.outcome();
                                final var firstOutcomeAt = state.outcomeSource();
                                state.scheduleNextKafkaReceiptMessage();
                                broker.requireOriginal(state.schedule(), state.scheduleSource());
                                final var second = tls.anchor(
                                        manager, original, active.protection(), material.keys, targetName, io);
                                assertTrue(second.binding().scanStartOffset()
                                        > active.binding().scanStartOffset());
                                final var secondAdoption = admitAndAdopt(
                                        catalog,
                                        second,
                                        state,
                                        credential.get(),
                                        leases,
                                        lease,
                                        broker,
                                        observer,
                                        key,
                                        2);
                                assertArrayEquals(
                                        adoption.protection().artifactDigest(),
                                        secondAdoption.protection().artifactDigest());
                                assertFalse(java.util.Arrays.equals(
                                        adoption.anchor().artifactDigest(),
                                        secondAdoption.anchor().artifactDigest()));
                                assertFalse(java.util.Arrays.equals(
                                        first.systemMutationId(),
                                        state.admission().systemMutationId()));
                                assertFalse(java.util.Arrays.equals(
                                        first.mutationHash(), state.admission().mutationHash()));
                                TargetBaselinePublicationFixture.assertSystemResult(state.store(), first, firstAt);
                                TargetBaselinePublicationFixture.assertSystemResult(
                                        state.store(), firstOutcome, firstOutcomeAt);
                                withManaged(endpoint, prefix + "/v6-shared-observer", resources, io, reopened -> {
                                    try (var verifier = tls.openManager(managerImage, material.keys)) {
                                        final var independent = TargetKafkaReceiptMtlsFixture.attached(
                                                        reopened,
                                                        prefix,
                                                        directory,
                                                        legacy,
                                                        activeManagement,
                                                        material.keys,
                                                        rootAuthority,
                                                        verifier)
                                                .catalog();
                                        final var oldAnchor =
                                                independent.requireAnchor(active.protection(), active.binding());
                                        final var newAnchor =
                                                independent.requireAnchor(second.protection(), second.binding());
                                        independent.requirePrepared(active.protection(), oldAnchor, first);
                                        independent.requirePrepared(second.protection(), newAnchor, state.admission());
                                        final var version = observer.client()
                                                .get(key)
                                                .version()
                                                .versionId();
                                        independent.bindPrepared(active.protection(), oldAnchor, first);
                                        independent.bindPrepared(second.protection(), newAnchor, state.admission());
                                        assertEquals(
                                                version,
                                                observer.client()
                                                        .get(key)
                                                        .version()
                                                        .versionId());
                                        if (checkpointHistory != null) {
                                            TargetKafkaReceiptCheckpointFixture.verify(
                                                    directory.resolve("v6-shared-checkpoint"),
                                                    state,
                                                    checkpointHistory,
                                                    secondAdoption,
                                                    independent,
                                                    broker,
                                                    leases,
                                                    lease);
                                        }
                                    }
                                    return null;
                                });
                                System.out.printf(
                                        "K2 shared protection: exact prepared Source %d/%d, scan anchors %d/%d, "
                                                + "slot sequence=2 pending; independent bind retries wrote zero%n",
                                        firstAt.offset(),
                                        state.admissionSource().offset(),
                                        active.binding().scanStartOffset(),
                                        second.binding().scanStartOffset());
                            }
                            if (cold) {
                                broker.closeSourceWriter();
                                return new TargetKafkaReceiptColdFixture.Prior(
                                        new TargetNativeRecoveryRealKafkaTest.Prior(
                                                material,
                                                state.retryPolicy(),
                                                state.admission(),
                                                state.admissionSource(),
                                                state.attemptBudget(),
                                                lease,
                                                state.store().metadata().storeIncarnation()),
                                        active,
                                        activeManagement);
                            }
                            return null;
                        }
                    });
                } finally {
                    assertTrue(leases.release(lease));
                }
            }
        }
    }

    private static TargetBaselinePublicationFixture.Source source(
            TargetBaselineKafkaBroker broker,
            TargetProtocolStoreTestFixture material,
            OxiaOwnerLeaseStore leases,
            AtomicReference<OwnerLease> activated) {
        return new TargetBaselinePublicationFixture.Source() {
            @Override
            public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
                final var lease = activated.get();
                if (lease == null) {
                    assertArrayEquals(material.rootOperation.mutation().encodeFrame(), mutation.encodeFrame());
                } else if (mutation.type() == SystemMutationType.TARGET_PUBLISH_ADMISSION
                        || mutation.type() == SystemMutationType.PUBLISH_OUTCOME) {
                    TargetNativeRecoveryRealKafkaTest.requirePublishWriter(leases, lease, mutation);
                } else {
                    requireCurrent(leases, lease);
                }
                final var at = broker.append(mutation);
                broker.requireOriginal(mutation, at);
                return at;
            }

            @Override
            public KafkaSourcePosition append(PreparedCommand command) throws Exception {
                requireCurrent(leases, activated.get());
                final var at = broker.append(command);
                broker.requireOriginal(command, at);
                return at;
            }
        };
    }

    private static TargetKafkaReceiptControlArtifact management(
            TargetKafkaReceiptMtlsFixture tls,
            TargetKafkaLegacyCatalogUpgradeRealTest.ReceiptTopic receipt,
            TargetKafkaReceiptControlArtifact legacy,
            CanonicalTargetPartition physical,
            TargetBaselinePublicationFixture state,
            TargetBaselinePublicationFixture.OriginalControl open,
            KafkaSourcePosition openSource)
            throws Exception {
        final var root = TargetKafkaReceiptManagementImage.decode(legacy.image());
        final var context = state.channel().context();
        final var profiles =
                TargetBaselinePublicationFixture.queueProfiles(physical, context.sourceShard(), receipt.capability());
        final var image = new TargetKafkaReceiptManagementImage(
                receipt.resource(),
                receipt.name(),
                profiles.capability(),
                context.controlScopeRef(),
                bytes(16, 0x77),
                List.of(TargetKafkaReceiptMtlsFixture.MANAGER),
                List.of(TargetKafkaReceiptMtlsFixture.WORKER),
                root.deploymentRootDigest(),
                KafkaClientArtifactTargetReceiptManagement.configurationFingerprint(tls.manager()),
                Bytes.sha256(
                        receipt.resource().canonicalBytes(),
                        openSource.canonicalBytes(),
                        open.registration().canonicalBytes()));
        return TargetKafkaReceiptControlArtifact.signManagement(
                image, open.registration(), openSource, state.fixture().keys.getPrivate());
    }

    private static TargetExternalEvidenceStore.Adoption admitAndAdopt(
            OxiaSyncTargetKafkaReceiptProtectionCatalog catalog,
            TargetKafkaReceiptMtlsFixture.Active active,
            TargetBaselinePublicationFixture state,
            TargetKafkaK2CredentialFixture credential,
            OxiaOwnerLeaseStore leases,
            OwnerLease lease,
            TargetBaselineKafkaBroker broker,
            OxiaSyncOwnerLeaseBackend.ClientHandle observer,
            String rootKey,
            long expectedSequence)
            throws Exception {
        final var anchor = catalog.requireAnchor(active.protection(), active.binding());
        final var protectionKey =
                catalog.protectionObjectKey(active.protection().protection());
        final var anchorKey = catalog.anchorObjectKey(anchor.digest());
        final var accounting = state.fixture().rootRequest.next().accounting();
        final var allocated = accounting
                .externalEvidenceCharge(Bytes.utf8(anchorKey).length, anchor.canonicalBytes().length)
                .add(TargetRecoveryEvidenceOwner.maximumRecoveryCharge(accounting));
        final long wait = state.deliverAtEpochMs() - System.currentTimeMillis();
        if (wait > 0) {
            assertTrue(wait <= 1_000);
            TimeUnit.MILLISECONDS.sleep(wait);
        }
        final var admitted = state.admit(
                System.currentTimeMillis(),
                new TargetBaselinePublicationFixture.KafkaReceiptPreparation(
                        active.binding(),
                        allocated,
                        image -> {
                            requireCurrent(leases, lease);
                            credential.requireCurrent(state.channel());
                            catalog.requireAnchor(active.protection(), active.binding());
                            catalog.bindPrepared(active.protection(), anchor, image);
                            catalog.requirePrepared(active.protection(), anchor, image);
                        },
                        (image, at) -> materialization(catalog, active, credential, image, at)));
        assertEquals(6, admitted.body().bodyVersion());
        assertEquals(
                CurrentSendWorkKind.PUBLISHING, admitted.message().runtime().currentWorkKind());
        assertEquals(
                TargetQuotaAttemptBudget.Phase.ADMITTED, state.attemptBudget().phase());
        assertEquals(allocated, state.attemptBudget().allocated());
        assertTrue(lease.matchesTargetPublishOwner(admitted.body().owner()));
        final var mapping = admitted.kafkaMapping();
        assertNotNull(mapping);
        assertEquals(expectedSequence, mapping.logicalSequence());
        mapping.requireOriginal(state.admission(), state.admissionSource());
        broker.requireOriginal(state.admission(), state.admissionSource());
        final TargetStoreBackend.ReadAuthority authority = (metadata, scope) -> {
            requireCurrent(leases, lease);
            assertEquals(state.fixture().scope, scope);
            assertArrayEquals(admitted.body().storeIncarnation(), metadata.storeIncarnation());
            return TargetNativeRecoveryRealKafkaTest.leaseGuard(leases, lease, state.store(), true);
        };
        final long sequence = state.store().shardMutationSequence();
        final var slot = state.backend()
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
                        authority);
        slot.requirePending(mapping);
        final var adoption = TargetExternalEvidenceStore.readAdoption(
                state.backend(), budget(), mapping, state.fixture().scope, state.fixture().lineage, authority);
        assertEquals(protectionKey, adoption.protection().exactKey());
        assertEquals(anchorKey, adoption.anchor().exactKey());
        requireCurrent(leases, lease);
        final var before = observer.client().get(rootKey);
        catalog.adopt(adoption);
        final var after = observer.client().get(rootKey);
        assertTrue(after.version().versionId() > before.version().versionId());
        assertEquals(sequence, state.store().shardMutationSequence());
        requireCurrent(leases, lease);
        return adoption;
    }

    private static TargetPublishAdmissionVerifier.MaterializationAuthority materialization(
            OxiaSyncTargetKafkaReceiptProtectionCatalog catalog,
            TargetKafkaReceiptMtlsFixture.Active active,
            TargetKafkaK2CredentialFixture credential,
            SystemMutation image,
            KafkaSourcePosition at) {
        final var anchor = catalog.requireAnchor(active.protection(), active.binding());
        final var body = TargetPublishAdmissionBody.decode(image.canonicalBody());
        credential.requireCurrent(body.channel());
        assertTrue(active.protection().authorizedAt().compareTo(at) < 0);
        final var original = new TargetKafkaReceiptExternalEvidence(
                active.protection(),
                catalog.protectionObjectKey(active.protection().protection()),
                anchor,
                catalog.anchorObjectKey(anchor.digest()));
        original.requireAdmission(body);
        catalog.requirePrepared(active.protection(), anchor, image);
        return new TargetPublishAdmissionVerifier.MaterializationAuthority() {
            @Override
            public void requirePrepared(SystemMutation actual) {
                assertArrayEquals(image.encodeFrame(), actual.encodeFrame());
            }

            @Override
            public void requireAuthorized(TargetPublishAdmissionBody actual, SourcePosition source) {
                assertArrayEquals(body.canonicalBytes(), actual.canonicalBytes());
                assertEquals(at, source);
            }

            @Override
            public TargetKafkaReceiptExternalEvidence externalEvidence(
                    TargetPublishAdmissionBody actual, SourcePosition source) {
                requireAuthorized(actual, source);
                return original;
            }
        };
    }
}
